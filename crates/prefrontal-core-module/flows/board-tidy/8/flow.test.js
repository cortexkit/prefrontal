import { expect, test } from 'bun:test';

const source = await Bun.file(new URL('flow.js', import.meta.url)).text();
const AsyncFunction = Object.getPrototypeOf(async function () {}).constructor;
const run = new AsyncFunction('self', 'ops', 'kv', 'sink', 'Date', source);
const MINUTE = 60 * 1000;
const HOUR = 60 * MINUTE;
const DUE = 7 * HOUR;
const SELF = 'target-owner';
const REF = `item:${SELF}/target`;
const WAIT = {
  agent_id: 'waiting-owner', name: 'Waiter', lane_title: 'Waiting lane',
  lane_id: 'waiting-lane', item_id: 'waiting-item', text: 'Dependent item',
  wait_ref: REF, eta_ms: DUE, eta_source: 'wait_item_no_eta',
};

function fixture() {
  const memory = new Map();
  const deliveries = [];
  const withdrawals = [];
  const digest = async (agent, item, action, options) => {
    deliveries.push({agent, item, action, options});
  };
  digest.withdraw = async (agent, options) => { withdrawals.push({agent, options}); };
  async function tickWithReplies(now, board, waits, agent = SELF) {
    class Clock extends Date { static now() { return now; } }
    const ops = {call: async (module, op) => {
      if (module !== 'prefrontal') throw new Error(module);
      if (op === 'board.read') return board;
      if (op === 'board.waits_on_me') return waits;
      if (op === 'work.unsettled') return {items: []};
      throw new Error(op);
    }};
    const kv = {get: key => memory.get(key), set: (key, value) => memory.set(key, value),
      delete: key => memory.delete(key)};
    await run({agent_id: agent}, ops, kv, {digest}, Clock);
  }
  return {
    deliveries, withdrawals, tickWithReplies,
    async tick(now, waits, target = {id: 'target', state: 'active'}) {
      const board = {boards: [{agent_id: SELF, board: {laneBlocks: [
        {id: 'target-lane', status: 'open', items: [target]},
      ]}}]};
      await tickWithReplies(now, board, {items: waits});
    },
  };
}

async function tickRetiredTargetFixture() {
  const {now_ms, board, waits} = await Bun.file(new URL('retired-target.fixture.json', import.meta.url)).json();
  const f = fixture();
  await f.tickWithReplies(now_ms, board, waits, board.boards[0].agent_id);
  return f.deliveries.flatMap(({item}) => item.data.entries);
}

test('board tidy does not report a done target in a retired lane as missing', async () => {
  const entries = await tickRetiredTargetFixture();
  expect(entries.map(entry => entry.item_text)).not.toContain('Wait for release');
});

test('board tidy still reports a dropped target as missing', async () => {
  const entries = await tickRetiredTargetFixture();
  expect(entries).toContainEqual(expect.objectContaining({
    rule: 'missing_wait_item', item_text: 'Wait for delivery',
  }));
});

test('board tidy wakes the target owner at the wait deadline and repeats after two hours', async () => {
  const f = fixture();
  await f.tick(DUE - 1, [WAIT]);
  expect(f.deliveries).toHaveLength(0);
  await f.tick(DUE, [WAIT]);
  expect(f.deliveries).toHaveLength(1);
  const [delivery] = f.deliveries;
  expect(delivery.agent).toBe(SELF);
  expect(delivery.action).toBe('wake');
  expect(delivery.item.body).toContain(REF);
  expect(delivery.item.data.entries[0]).toMatchObject({
    rule: 'item_wait_no_eta', agent_id: WAIT.agent_id, lane_id: WAIT.lane_id,
    item_id: WAIT.item_id, ref: REF, since_ms: DUE,
  });
  await f.tick(DUE + 2 * HOUR - 1, [WAIT]);
  expect(f.deliveries).toHaveLength(1);
  await f.tick(DUE + 2 * HOUR, [WAIT]);
  expect(f.deliveries.map(({action}) => action)).toEqual(['wake', 'wake']);
  expect(f.deliveries[1].options).toEqual(delivery.options);
  await f.tick(DUE + 2 * HOUR + 1, [WAIT]);
  expect(f.deliveries).toHaveLength(2);
});

test('board tidy withdraws the no-ETA reminder when an ETA is set, the item is done, or the wait ends', async () => {
  for (const [waits, target] of [
    [[{...WAIT, eta_source: undefined, eta_ms: DUE + 4 * HOUR}], {id: 'target', state: 'active', eta_ms: DUE + 4 * HOUR}],
    [[{...WAIT, eta_source: undefined, eta_ms: null}], {id: 'target', state: 'done'}],
    [[], undefined],
  ]) {
    const f = fixture();
    await f.tick(DUE, [WAIT]);
    await f.tick(DUE + HOUR, waits, target);
    await f.tick(DUE + 3 * HOUR, waits, target);
    expect(f.deliveries.map(({action}) => action)).toEqual(['wake']);
    expect(f.withdrawals).toEqual([{agent: SELF, options: f.deliveries[0].options}]);
  }
});

test('board tidy does not repeat unchanged direct peer waits', async () => {
  const f = fixture();
  const peer = {...WAIT, wait_ref: `peer:${SELF}`, eta_source: undefined};
  await f.tick(DUE, [peer]);
  await f.tick(DUE + 2 * HOUR, [peer]);
  expect(f.deliveries.map(({action}) => action)).toEqual(['wake']);
});

test('board tidy repeats ended waits after two hours until the item is done', async () => {
  const f = fixture();
  const terminal = HOUR;
  const first = terminal + 30 * MINUTE;
  const repeat = first + 2 * HOUR;
  const blocked = {id: 'target', text: 'Integrate delivery', state: 'blocked', changed_at_ms: 0,
    wait: {ref: 'flow:delivery', ref_state: 'terminal', ref_terminal_at_ms: terminal}};

  await f.tick(first - 1, [], blocked);
  expect(f.deliveries).toHaveLength(0);
  await f.tick(first, [], blocked);
  expect(f.deliveries).toHaveLength(1);
  expect(f.deliveries[0]).toMatchObject({action: 'wake', item: {data: {rule: 'wait_ended'}}});

  await f.tick(repeat - 1, [], blocked);
  expect(f.deliveries).toHaveLength(1);
  await f.tick(repeat, [], blocked);
  expect(f.deliveries.map(({action}) => action)).toEqual(['wake', 'wake']);
  expect(f.deliveries[1].options).toEqual(f.deliveries[0].options);

  const done = {...blocked, state: 'done', changed_at_ms: repeat + 1};
  await f.tick(done.changed_at_ms, [], done);
  expect(f.withdrawals).toEqual([{agent: SELF, options: f.deliveries[0].options}]);
  await f.tick(repeat + 2 * HOUR, [], done);
  expect(f.deliveries.filter(({item}) => item.data.rule === 'wait_ended')).toHaveLength(2);
});

test('board tidy repeats stale pending items daily and resets the clock after a follow-up edit', async () => {
  const f = fixture();
  const first = 6 * HOUR;
  const repeat = first + 24 * HOUR;
  const pending = {id: 'target', text: 'Plan next work', state: 'pending',
    changed_at_ms: 0, content_changed_at_ms: 0};

  await f.tick(first - 1, [], pending);
  expect(f.deliveries).toHaveLength(0);
  await f.tick(first, [], pending);
  expect(f.deliveries).toHaveLength(1);
  expect(f.deliveries[0]).toMatchObject({action: 'wake', item: {data: {rule: 'stale_pending'}}});

  await f.tick(repeat - 1, [], pending);
  expect(f.deliveries).toHaveLength(1);
  await f.tick(repeat, [], pending);
  expect(f.deliveries.map(({action}) => action)).toEqual(['wake', 'wake']);
  expect(f.deliveries[1].options).toEqual(f.deliveries[0].options);

  const editedAt = repeat + HOUR;
  const edited = {...pending, follow_up: 'Outline the plan', changed_at_ms: editedAt,
    content_changed_at_ms: editedAt};
  await f.tick(editedAt, [], edited);
  expect(f.withdrawals).toEqual([{agent: SELF, options: f.deliveries[0].options}]);
  const reset = editedAt + 6 * HOUR;
  await f.tick(reset - 1, [], edited);
  expect(f.deliveries).toHaveLength(2);
  await f.tick(reset, [], edited);
  expect(f.deliveries.map(({action}) => action)).toEqual(['wake', 'wake', 'wake']);
  await f.tick(reset + 24 * HOUR - 1, [], edited);
  expect(f.deliveries).toHaveLength(3);
  await f.tick(reset + 24 * HOUR, [], edited);
  expect(f.deliveries.map(({action}) => action)).toEqual(['wake', 'wake', 'wake', 'wake']);
});
