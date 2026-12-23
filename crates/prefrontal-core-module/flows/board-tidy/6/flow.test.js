import { expect, test } from 'bun:test';

const source = await Bun.file(new URL('flow.js', import.meta.url)).text();
const AsyncFunction = Object.getPrototypeOf(async function () {}).constructor;
const run = new AsyncFunction('self', 'ops', 'kv', 'sink', 'Date', source);
const HOUR = 60 * 60 * 1000;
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
  return {
    deliveries, withdrawals,
    async tick(now, waits, target = {id: 'target', state: 'active'}) {
      class Clock extends Date { static now() { return now; } }
      const ops = {call: async (module, op) => {
        if (module !== 'prefrontal') throw new Error(module);
        if (op === 'board.read') return {boards: [{agent_id: SELF, board: {laneBlocks: [
          {id: 'target-lane', status: 'open', items: [target]},
        ]}}]};
        if (op === 'board.waits_on_me') return {items: waits};
        if (op === 'work.unsettled') return {items: []};
        throw new Error(op);
      }};
      const kv = {get: key => memory.get(key), set: (key, value) => memory.set(key, value),
        delete: key => memory.delete(key)};
      await run({agent_id: SELF}, ops, kv, {digest}, Clock);
    },
  };
}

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
