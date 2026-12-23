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
  const {now_ms, board, waits} = await Bun.file(new URL('../8/retired-target.fixture.json', import.meta.url)).json();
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

// The rules below were added in version 9. Each test builds a synthetic board
// reply in the shape board.read and board.waits_on_me return.
const DAY = 24 * HOUR;
const PEER = 'peer-owner';

function boardReply(lanes) {
  return {boards: [{agent_id: SELF, board: {laneBlocks: lanes}}]};
}

function lane(items, status = 'open', id = 'target-lane') {
  return {id, title: 'Target lane', status, updated_at_ms: 0, items};
}

function rules(deliveries) {
  return deliveries.map(({item}) => item.data.rule);
}

function lastOf(deliveries, rule) {
  return deliveries.filter(({item}) => item.data.rule === rule).at(-1);
}

test('an item pushed back three times asks for a decision instead of a new date', async () => {
  const f = fixture();
  const item = {id: 'target', text: 'Ship report', state: 'pending', changed_at_ms: 0,
    content_changed_at_ms: 0, eta_ms: HOUR, eta_pushback_count: 3};
  await f.tickWithReplies(2 * HOUR, boardReply([lane([item])]), {items: []});
  expect(rules(f.deliveries)).toEqual(['pushed_back']);
  const [delivery] = f.deliveries;
  expect(delivery.action).toBe('wake');
  expect(delivery.item.title).toBe('1 board item pushed back 3 or more times needs a decision.');
  expect(delivery.item.body).toContain('pushed back 3 times');
  expect(delivery.item.data.entries[0]).toMatchObject({
    rule: 'pushed_back', item_id: 'target', eta_pushback_count: 3, eta_ms: HOUR,
  });
});

test('a new date does not clear the pushed-back reminder, which repeats daily', async () => {
  const f = fixture();
  const item = {id: 'target', text: 'Ship report', state: 'active', changed_at_ms: 0, eta_ms: HOUR,
    eta_pushback_count: 3};
  await f.tickWithReplies(HOUR, boardReply([lane([item])]), {items: []});
  const redated = {...item, eta_ms: 5 * HOUR, eta_pushback_count: 4, changed_at_ms: 2 * HOUR};
  await f.tickWithReplies(2 * HOUR, boardReply([lane([redated])]), {items: []});
  expect(f.withdrawals).toEqual([]);
  expect(f.deliveries.map(({action}) => action)).toEqual(['wake', 'silent']);
  await f.tickWithReplies(HOUR + DAY - 1, boardReply([lane([redated])]), {items: []});
  expect(f.deliveries).toHaveLength(2);
  await f.tickWithReplies(HOUR + DAY, boardReply([lane([redated])]), {items: []});
  expect(f.deliveries.map(({action}) => action)).toEqual(['wake', 'silent', 'wake']);
  expect(lastOf(f.deliveries, 'pushed_back').item.data.entries[0].eta_pushback_count).toBe(4);
});

test('the pushed-back reminder clears once the item is done, blocked on a wait, or removed', async () => {
  const item = {id: 'target', text: 'Ship report', state: 'pending', changed_at_ms: 0, eta_ms: HOUR,
    eta_pushback_count: 5};
  const blocked = {...item, state: 'blocked', eta_ms: undefined,
    wait: {on: 'Peer', ref: `peer:${PEER}`, since_ms: HOUR, ref_state: 'pending'}};
  for (const next of [[{...item, state: 'done'}], [blocked], []]) {
    const f = fixture();
    await f.tickWithReplies(HOUR, boardReply([lane([item])]), {items: []});
    await f.tickWithReplies(2 * HOUR, boardReply([lane(next)]), {items: []});
    expect(f.withdrawals).toEqual([{agent: SELF, options: f.deliveries[0].options}]);
  }
});

test('fewer than three push-backs keep the plain ETA reminder', async () => {
  const f = fixture();
  const item = {id: 'target', text: 'Ship report', state: 'active', changed_at_ms: 0, eta_ms: HOUR,
    eta_pushback_count: 2};
  await f.tickWithReplies(2 * HOUR, boardReply([lane([item])]), {items: []});
  expect(rules(f.deliveries)).toEqual(['eta_passed']);
});

function waitOnPeerItem(target, since = 0) {
  return {id: 'waiter', text: 'Use their API', state: 'blocked', changed_at_ms: since,
    wait: {on: 'Peer', ref: `item:${PEER}/api`, since_ms: since, ref_state: 'pending', target_item: target},
    ...(Number.isFinite(target?.eta_ms) ? {eta_ms: target.eta_ms, eta_source: 'wait'} :
      {eta_ms: since + 6 * HOUR, eta_source: 'wait_item_no_eta'})};
}

test('a wait on another agent\'s undated item reminds the waiter after six hours, then daily', async () => {
  const f = fixture();
  const item = waitOnPeerItem({state: 'active'});
  await f.tickWithReplies(6 * HOUR - 1, boardReply([lane([item])]), {items: []});
  expect(rules(f.deliveries)).not.toContain('item_wait_overdue');
  await f.tickWithReplies(6 * HOUR, boardReply([lane([item])]), {items: []});
  const first = lastOf(f.deliveries, 'item_wait_overdue');
  expect(first.action).toBe('wake');
  expect(first.item.body).toContain(`item:${PEER}/api`);
  expect(first.item.body).toContain('has no ETA');
  expect(first.item.data.entries[0]).toMatchObject({
    rule: 'item_wait_overdue', item_id: 'waiter', ref: `item:${PEER}/api`, target_agent_id: PEER,
    since_ms: 6 * HOUR,
  });
  await f.tickWithReplies(6 * HOUR + DAY, boardReply([lane([item])]), {items: []});
  expect(f.deliveries.filter(({item}) => item.data.rule === 'item_wait_overdue')
    .map(({action}) => action)).toEqual(['wake', 'wake']);
});

test('a wait on another agent\'s item past its ETA reminds the waiter; a future ETA or a done item does not', async () => {
  const late = fixture();
  await late.tickWithReplies(3 * HOUR, boardReply([lane([waitOnPeerItem({state: 'active', eta_ms: 2 * HOUR})])]),
    {items: []});
  expect(lastOf(late.deliveries, 'item_wait_overdue').item.data.entries[0]).toMatchObject({
    target_eta_ms: 2 * HOUR, since_ms: 2 * HOUR,
  });
  for (const target of [{state: 'active', eta_ms: 8 * HOUR}, {state: 'done'}]) {
    const f = fixture();
    await f.tickWithReplies(7 * HOUR, boardReply([lane([waitOnPeerItem(target)])]), {items: []});
    expect(rules(f.deliveries)).not.toContain('item_wait_overdue');
  }
});

test('the owner of a late item another agent waits on is reminded daily until it sets a new ETA', async () => {
  const f = fixture();
  const own = {id: 'target', text: 'Publish API', state: 'active', changed_at_ms: 0, eta_ms: HOUR};
  const waiter = {...WAIT, eta_source: undefined, eta_ms: HOUR};
  await f.tickWithReplies(2 * HOUR, boardReply([lane([own])]), {items: [waiter]});
  const first = lastOf(f.deliveries, 'item_wait_overdue');
  expect(first.action).toBe('wake');
  expect(first.item.body).toContain(`item:${WAIT.agent_id}/${WAIT.item_id}`);
  expect(first.item.data.entries[0]).toMatchObject({
    rule: 'item_wait_overdue', agent_id: WAIT.agent_id, item_id: WAIT.item_id, ref: REF, since_ms: HOUR,
  });
  await f.tickWithReplies(2 * HOUR + DAY, boardReply([lane([own])]), {items: [waiter]});
  expect(f.deliveries.filter(({item}) => item.data.rule === 'item_wait_overdue')).toHaveLength(2);
  const redated = {...own, eta_ms: 2 * HOUR + DAY + 4 * HOUR};
  await f.tickWithReplies(2 * HOUR + DAY + HOUR, boardReply([lane([redated])]),
    {items: [{...waiter, eta_ms: redated.eta_ms}]});
  expect(f.withdrawals).toContainEqual({agent: SELF, options: first.options});
});

test('a wait on an ask the owner cannot open counts as ended and repeats every two hours', async () => {
  const f = fixture();
  const item = {id: 'target', text: 'Wait for the user', state: 'blocked', changed_at_ms: 0,
    wait: {on: 'user', ref: 'ask:ask_foreign', since_ms: 0, ref_state: 'pending', ref_unreadable: true}};
  await f.tickWithReplies(30 * MINUTE - 1, boardReply([lane([item])]), {items: []});
  expect(rules(f.deliveries)).not.toContain('wait_ended');
  await f.tickWithReplies(30 * MINUTE, boardReply([lane([item])]), {items: []});
  const first = lastOf(f.deliveries, 'wait_ended');
  expect(first.action).toBe('wake');
  expect(first.item.body).toContain('ask:ask_foreign');
  expect(first.item.data.entries[0]).toMatchObject({rule: 'wait_ended', ref_unreadable: true, since_ms: 0});
  await f.tickWithReplies(30 * MINUTE + 2 * HOUR, boardReply([lane([item])]), {items: []});
  expect(f.deliveries.filter(({item}) => item.data.rule === 'wait_ended')
    .map(({action}) => action)).toEqual(['wake', 'wake']);
});

test('a pending ask the owner can open stays out of the ended-wait reminder', async () => {
  const f = fixture();
  const item = {id: 'target', text: 'Wait for the user', state: 'blocked', changed_at_ms: 0,
    wait: {on: 'user', ref: 'ask:ask_own', since_ms: 0, ref_state: 'pending'}};
  await f.tickWithReplies(DAY, boardReply([lane([item])]), {items: []});
  expect(rules(f.deliveries)).not.toContain('wait_ended');
});

test('a lane whose status line is unchanged for three days is flagged daily until it changes', async () => {
  const f = fixture();
  const items = [{id: 'target', text: 'Draft plan', state: 'active', changed_at_ms: 0}];
  const tick = (now, status = 'Drafting') => f.tickWithReplies(now, boardReply([lane(items, status)]), {items: []});
  await tick(0);
  await tick(3 * DAY - 1);
  expect(rules(f.deliveries)).not.toContain('stale_lane');
  await tick(3 * DAY);
  const first = lastOf(f.deliveries, 'stale_lane');
  expect(first.action).toBe('wake');
  expect(first.item.body).toContain('"Drafting"');
  expect(first.item.data.entries[0]).toMatchObject({
    rule: 'stale_lane', lane_id: 'target-lane', status: 'Drafting', reasons: ['status_unchanged'],
    status_seen_since_ms: 0,
  });
  await tick(4 * DAY);
  expect(f.deliveries.filter(({item}) => item.data.rule === 'stale_lane')
    .map(({action}) => action)).toEqual(['wake', 'wake']);
  await tick(4 * DAY + HOUR, 'Reviewing');
  expect(f.withdrawals).toContainEqual({agent: SELF, options: first.options});
  await tick(7 * DAY + HOUR - 1, 'Reviewing');
  expect(f.deliveries.filter(({item}) => item.data.rule === 'stale_lane')).toHaveLength(2);
});

test('a lane whose open items all wait on others is flagged at once', async () => {
  const f = fixture();
  const waits = [
    {id: 'a', text: 'Wait on peer', state: 'blocked', changed_at_ms: 0,
      wait: {on: 'Peer', ref: `peer:${PEER}`, since_ms: 0, ref_state: 'pending'}},
    {id: 'b', text: 'Wait on user', state: 'blocked', changed_at_ms: 0,
      wait: {on: 'user', ref: 'ask:ask_own', since_ms: 0, ref_state: 'pending'}},
    {id: 'c', text: 'Finished', state: 'done', changed_at_ms: 0},
  ];
  await f.tickWithReplies(HOUR, boardReply([lane(waits)]), {items: []});
  expect(lastOf(f.deliveries, 'stale_lane').item.data.entries[0]).toMatchObject({
    reasons: ['all_waiting'], open_count: 2, waiting_count: 2,
  });
  const selfWait = {id: 'd', text: 'Wait on own item', state: 'blocked', changed_at_ms: 0,
    wait: {on: 'Self', ref: `item:${SELF}/a`, since_ms: 0, ref_state: 'pending'}};
  const g = fixture();
  await g.tickWithReplies(HOUR, boardReply([lane([...waits, selfWait])]), {items: []});
  expect(rules(g.deliveries)).not.toContain('stale_lane');
});

test('lane status memory forgets lanes that leave the board and skips completed lanes', async () => {
  const f = fixture();
  const active = lane([{id: 'a', text: 'Work', state: 'active', changed_at_ms: 0}], 'Busy', 'lane-a');
  const done = lane([{id: 'b', text: 'Shipped', state: 'done', changed_at_ms: 0}], 'Done', 'lane-b');
  await f.tickWithReplies(0, boardReply([active, done]), {items: []});
  await f.tickWithReplies(3 * DAY, boardReply([active, done]), {items: []});
  const stale = lastOf(f.deliveries, 'stale_lane').item.data.entries;
  expect(stale.map(entry => entry.lane_id)).toEqual(['lane-a']);
  expect(rules(f.deliveries)).toContain('lane_done');
  // lane-a is retired: board.read leaves it out, so its clock restarts if it returns.
  await f.tickWithReplies(3 * DAY + HOUR, boardReply([done]), {items: []});
  await f.tickWithReplies(3 * DAY + 2 * HOUR, boardReply([active, done]), {items: []});
  await f.tickWithReplies(6 * DAY, boardReply([active, done]), {items: []});
  expect(f.deliveries.filter(({item}) => item.data.rule === 'stale_lane')).toHaveLength(1);
});
