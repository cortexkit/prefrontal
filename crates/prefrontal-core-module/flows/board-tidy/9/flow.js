const MINUTE = 60 * 1000;
const HOUR = 60 * MINUTE;
const RULES = ['wait_ended', 'eta_passed', 'stale_wait', 'stale_pending', 'idle_pending', 'stale_active',
  'lane_done', 'unreviewed_delivery', 'unsettled_merged', 'pushed_back', 'item_wait_overdue', 'stale_lane'];
// Entry rules within the shared ETA digest, not separate lists.
const MISSING_WAIT_ITEM = 'missing_wait_item';
const ITEM_WAIT_NO_ETA = 'item_wait_no_eta';
const REPEAT_CLOCKS = {
  wait_ended: {field: 'wait_ended_wake_ms', interval: 2 * HOUR},
  eta_passed: {field: 'item_wait_wake_ms', interval: 2 * HOUR},
  stale_pending: {field: 'stale_pending_wake_ms', interval: 24 * HOUR},
  pushed_back: {field: 'pushed_back_wake_ms', interval: 24 * HOUR},
  item_wait_overdue: {field: 'item_wait_overdue_wake_ms', interval: 24 * HOUR},
  stale_lane: {field: 'stale_lane_wake_ms', interval: 24 * HOUR},
};
// An item whose date was pushed back this many times needs a decision, not
// another date. Core counts each write that moves a stored date later.
const PUSHBACK_DECISION_AFTER = 3;
// Core gives a wait on an undated item six hours before calling the item late;
// the waiter's own reminder starts at the same point.
const ITEM_NO_ETA_AFTER = 6 * HOUR;
// A lane's status line unchanged this long is stale. The board does not record
// when a status line changed, so this flow remembers when it first saw each
// lane's current status text; a reset memory restarts every lane's clock.
const STALE_LANE_AFTER = 3 * 24 * HOUR;
const LANE_STATUS_KEY = 'lane_status_seen';
// A merged delivery nudges its owner once it has been seen merged and
// unsettled for this long, counted from the first run that saw it merged:
// core does not report when the merge happened.
const UNSETTLED_DELAY = 20 * MINUTE;
const UNREVIEWED_DELAY = 30 * MINUTE;
// An owner can deliberately hold a batch for review while new deliveries keep
// reaching the review threshold. Only this list needs a wake cooldown.
const UNREVIEWED_WAKE_COOLDOWN = 3 * HOUR;
const UNREVIEWED_DELIVERIES_SHOWN = 10;
// One KV value holds the first-seen time of every merged, owned, unsettled
// delivery. At most 384 ids of at most 128 bytes, each with a timestamp, keep
// it below the 64 KiB value limit.
const UNSETTLED_SEEN_KEY = 'unsettled_seen';
const UNSETTLED_SEEN_CAP = 384;
const UNSETTLED_ID_BYTES = 128;
const UNSETTLED_REF_BYTES = 256;
// Dependents listed per delivery; the rest are counted.
const UNSETTLED_BLOCKS_SHOWN = 16;
const UNREVIEWED_BLOCKS_SHOWN = 3;
const WAITS_PAGE_LIMIT = 16;
// Bound the number of reads as well as the size of each reply.
const WAITS_MAX_PAGES = 16;

function utf8Bytes(value) {
  // Native regexp scanning skips ASCII without running JavaScript per character.
  return value.replace(/[\u0080-\u07ff]|[\ud800-\udbff][\udc00-\udfff]|[\u0800-\uffff]/g,
    char => char.length === 2 ? 'xxxx' : char.charCodeAt(0) <= 0x7ff ? 'xx' : 'xxx').length;
}

function cut(value, bytes) {
  value = String(value);
  if (value.length <= bytes && utf8Bytes(value) <= bytes) return value;
  let out = '';
  let size = 0;
  for (const char of value) {
    const code = char.codePointAt(0);
    const next = code <= 0x7f ? 1 : code <= 0x7ff ? 2 : code <= 0xffff ? 3 : 4;
    if (size + next > bytes) break;
    out += char;
    size += next;
  }
  return out;
}

function bounded(item, bodyLimit = 4096, dataLimit = 8192) {
  item.title = cut(item.title, 200).slice(0, 200);
  item.body = cut(item.body, bodyLimit);
  // Cache JSON string sizes; replacing a string leaves keys and punctuation unchanged.
  const size = value => utf8Bytes(JSON.stringify(value));
  let dataBytes = size(item.data);
  if (dataBytes > dataLimit) {
    const fields = [];
    function strings(object) {
      for (const key of Object.keys(object)) {
        if (typeof object[key] === 'string') fields.push({object, key, bytes: utf8Bytes(object[key]), jsonBytes: size(object[key])});
        else if (object[key] && typeof object[key] === 'object') strings(object[key]);
      }
    }
    strings(item.data);
    while (dataBytes > dataLimit) {
      let longest = fields[0];
      for (const field of fields) if (field.bytes > longest.bytes) longest = field;
      const {object, key} = longest;
      object[key] = cut(object[key], Math.floor(longest.bytes / 2));
      const next = size(object[key]);
      dataBytes += next - longest.jsonBytes;
      longest.bytes = utf8Bytes(object[key]);
      longest.jsonBytes = next;
    }
  }
  let itemBytes = size(item);
  let bodyBytes = size(item.body);
  while (itemBytes > 16384) {
    item.body = cut(item.body, Math.floor(utf8Bytes(item.body) / 2));
    const next = size(item.body);
    itemBytes += next - bodyBytes;
    bodyBytes = next;
  }
  return item;
}

function replacementKey(data) {
  const key = `board_nudge:${data.agent_id}:${data.rule}`;
  return utf8Bytes(key) <= 200 ? key : null;
}

function boardLanes(board, skipped) {
  const blocks = Array.isArray(board.laneBlocks) ? board.laneBlocks : [];
  const lanes = [];
  for (const lane of blocks) {
    if (lane === null || typeof lane !== 'object' || Array.isArray(lane) ||
        typeof lane.id !== 'string' || !Array.isArray(lane.items)) {
      skipped.lane_blocks++;
      continue;
    }
    const items = lane.items.filter(item => {
      if (item !== null && typeof item === 'object' && !Array.isArray(item) &&
          typeof item.id === 'string' && typeof item.state === 'string') return true;
      skipped.lane_items++;
      return false;
    });
    lanes.push({...lane, items});
  }
  return lanes;
}

function itemWait(wait) {
  return typeof wait?.ref === 'string' && /^item:([^/]+)\/(.+)$/.test(wait.ref);
}

function unresolvedItemWait(item) {
  return item?.eta_source === 'wait_unresolved' && itemWait(item.wait);
}

function itemWaitNeedsEta(peer) {
  return peer?.eta_source === 'wait_item_no_eta';
}

function removedWaitTarget(item) {
  return item?.wait?.ref_end === 'removed';
}

// Core flags a pending ask wait whose ask the owner's ask tool won't show (filed
// by another session or agent). The owner can't follow it up, so it counts as
// ended from the moment the wait began.
function unreadableAsk(item) {
  return item?.wait?.ref_unreadable === true && item.wait.ref_state !== 'terminal' &&
    typeof item.wait.ref === 'string' && item.wait.ref.startsWith('ask:');
}

// When an item's wait ended: the ref's end, or the wait's start for an ask the
// owner can't read.
function waitEndedAt(item) {
  const wait = item?.wait;
  if (wait?.ref_state === 'terminal' && Number.isFinite(wait.ref_terminal_at_ms)) return wait.ref_terminal_at_ms;
  return unreadableAsk(item) && Number.isFinite(wait.since_ms) ? wait.since_ms : undefined;
}

function needsDecision(item) {
  return (item?.state === 'pending' || item?.state === 'active') &&
    Number.isInteger(item.eta_pushback_count) && item.eta_pushback_count >= PUSHBACK_DECISION_AFTER;
}

// The owner of another agent's item named by a wait ref, or undefined.
function otherItemOwner(ref, agent) {
  const match = typeof ref === 'string' ? /^item:([^/]+)\/(.+)$/.exec(ref) : null;
  return match && match[1] !== agent ? match[1] : undefined;
}

// When a still-open wait on another agent's item became overdue: the item has
// no date (six hours into the wait) or its date passed. Undefined otherwise.
function itemWaitOverdueSince(item, agent, now) {
  const wait = item?.wait;
  if (item?.state !== 'blocked' || wait?.ref_state !== 'pending' || wait.declined_by != null ||
      otherItemOwner(wait.ref, agent) === undefined) return undefined;
  const target = wait.target_item;
  if (target && typeof target === 'object') {
    if (target.state === 'done') return undefined;
    if (Number.isFinite(target.eta_ms)) return target.eta_ms <= now ? target.eta_ms : undefined;
    return Number.isFinite(wait.since_ms) ? wait.since_ms + ITEM_NO_ETA_AFTER : undefined;
  }
  // A target on another machine's board carries no target_item; its date
  // reaches this item as a wait-derived ETA.
  if (!Number.isFinite(item.eta_ms)) return undefined;
  if (item.eta_source === 'wait_item_no_eta') return item.eta_ms;
  return item.eta_source === 'wait' && item.eta_ms <= now ? item.eta_ms : undefined;
}

function fnv(text) {
  let hash = 0x811c9dc5;
  for (const ch of text) {
    hash ^= ch.codePointAt(0);
    hash = Math.imul(hash, 0x01000193) >>> 0;
  }
  return hash.toString(16).padStart(8, '0');
}

// board.waits_on_me routes overdue peer waits to the peer. Resolved item waits
// follow the target item's ETA; ref-less waits and terminal or declined peer
// waits leave the next step to the waiting owner.
function etaBelongsToWait(wait) {
  const ref = wait?.ref;
  return itemWait(wait) || (typeof ref === 'string' && ref.startsWith('peer:') &&
    wait.ref_state !== 'terminal' && wait.declined_by == null);
}

// A duration for prose: minutes under an hour, hours under two days, then days.
function span(now, since) {
  const minutes = Math.max(0, Math.floor((now - since) / MINUTE));
  if (minutes < 60) return `${minutes} min`;
  const hours = Math.floor(minutes / 60);
  if (hours < 48) return `${hours} h`;
  const days = Math.floor(hours / 24);
  return `${days} days`;
}

function age(now, since) {
  return `${span(now, since)} ago`;
}

function shortText(value, max = 80) {
  const text = String(value ?? '');
  const chars = Array.from(text);
  return chars.length > max ? `${chars.slice(0, max - 1).join('')}…` : text;
}

function etaTime(now, eta) {
  const date = new Date(eta);
  const current = new Date(now);
  if (!Number.isFinite(date.getTime())) return 'unknown time';
  const time = `${String(date.getUTCHours()).padStart(2, '0')}:${String(date.getUTCMinutes()).padStart(2, '0')}Z`;
  if (date.getUTCFullYear() === current.getUTCFullYear() &&
      date.getUTCMonth() === current.getUTCMonth() && date.getUTCDate() === current.getUTCDate()) return time;
  return `${String(date.getUTCMonth() + 1).padStart(2, '0')}-${String(date.getUTCDate()).padStart(2, '0')} ${time}`;
}

function itemCondition(rule, item, since, now) {
  if (rule === 'wait_ended') {
    const ref = shortText(item.wait?.ref ?? item.wait?.on ?? 'its wait');
    if (unreadableAsk(item)) return `waits on ${ref}, an ask you can't open, so it will never end for you (waiting ${span(now, since)})`;
    return removedWaitTarget(item) ? `the item it waits on (${ref}) was removed ${age(now, since)}` :
      `wait on ${ref} ended ${age(now, since)}`;
  }
  if (rule === 'pushed_back') {
    const due = Number.isFinite(item.eta_ms) ? `, due ${etaTime(now, item.eta_ms)}` : ', no date';
    return `date pushed back ${item.eta_pushback_count} times (${item.state}${due})`;
  }
  if (rule === 'item_wait_overdue') {
    const target = item.wait.target_item;
    const late = (target && !Number.isFinite(target.eta_ms)) || item.eta_source === 'wait_item_no_eta' ?
      'has no ETA' : `ETA passed ${etaTime(now, since)}`;
    return `waits on ${shortText(item.wait.ref)} (${otherItemOwner(item.wait.ref)}), which ${late}`;
  }
  if (rule === 'eta_passed') {
    return unresolvedItemWait(item) ?
      `waits on ${shortText(item.wait.ref)}, which can't be found; check with its owner or re-point the wait` :
      `ETA passed ${etaTime(now, since)}`;
  }
  if (rule === 'stale_pending') return `planned, idle ${span(now, since)}, no ETA`;
  if (rule === 'idle_pending') return `planned, unchanged ${span(now, since)}, due ${etaTime(now, item.eta_ms)}`;
  if (rule === 'stale_wait') {
    if (item.wait?.on === 'user' && item.wait?.ref == null) {
      return `waiting ${span(now, since)} on the user with no ask`;
    }
    return `waiting ${span(now, since)} on ${shortText(item.wait?.ref ?? item.wait?.on ?? 'its wait')}, no ETA`;
  }
  if (rule === 'stale_active') return `active, unchanged ${span(now, since)}`;
  return `all items done ${age(now, since)}`;
}

function startPlanned(target) {
  return `Start ${target}, or block it on what it waits for (a peer, or an ask for the user). Moving the date doesn't count.`;
}

function digestInstruction(rule, entries) {
  if (rule === 'wait_ended') {
    const endedAction = 'Mark each item done, make it active, or point it at what you wait for now.';
    const unreadable = entries.some(({item}) => unreadableAsk(item)) ?
      ' For a wait on an ask you can\'t open: file your own ask if you still need the answer, or point the item at what you wait for now, or mark it done.' : '';
    if (!entries.some(({item}) => removedWaitTarget(item))) return endedAction + unreadable;
    const removedAction = 'Re-point the wait at what you now wait for, or mark the item done if it no longer needs it.';
    return (entries.every(({item}) => removedWaitTarget(item)) ? removedAction :
      `For ended waits: ${endedAction} For waits on removed items: ${removedAction}`) + unreadable;
  }
  if (rule === 'pushed_back') {
    return 'Decide each item now: mark it done, block it on the named thing it waits for, or remove it. A new date doesn\'t clear this reminder; it repeats daily until one of those happens.';
  }
  if (rule === 'item_wait_overdue') {
    const instructions = [];
    if (entries.some(({item}) => item)) {
      instructions.push('For your waits on other agents\' items: ask the owner when it will be done if you still need it, or point your item at something else, or mark it done.');
    }
    if (entries.some(({peer}) => peer)) {
      instructions.push('For your items that other agents wait on: set a new ETA, or decline the wait with the ref shown.');
    }
    return instructions.join(' ');
  }
  if (rule === 'stale_lane') {
    return 'Update each lane\'s status line to say where its work stands, or retire the lane if nothing in it is still yours to do.';
  }
  if (rule === 'eta_passed') {
    const directWaits = entries.some(({peer, missingItemId}) => peer && missingItemId === undefined && !itemWaitNeedsEta(peer));
    const itemWaits = entries.some(({peer}) => itemWaitNeedsEta(peer));
    const missingItems = entries.some(({missingItemId}) => missingItemId !== undefined);
    const unresolvedWaits = entries.some(({item}) => unresolvedItemWait(item));
    const plannedItems = entries.some(({item}) => item?.state === 'pending' && !unresolvedItemWait(item));
    const directAction = 'commit with an item on your own board with an ETA, or decline with the ref shown.';
    if (!missingItems && !plannedItems && !unresolvedWaits && !itemWaits) return directWaits ?
      `For your items, mark each done or set a new ETA; for peer waits, ${directAction}` :
      'Mark each done, or set a new ETA.';
    const instructions = [];
    if (plannedItems) instructions.push(startPlanned('each planned item'));
    if (entries.some(({item}) => item && item.state !== 'pending' && !unresolvedItemWait(item))) {
      instructions.push(plannedItems ? 'For other items on your board, mark each done or set a new ETA.' :
        'For items on your board, mark each done or set a new ETA.');
    }
    if (directWaits) instructions.push(`For direct peer waits, ${directAction}`);
    if (itemWaits) instructions.push('Set an ETA on each of your items that others wait on, or mark it done if it\'s finished.');
    if (missingItems) instructions.push('Restore the missing items, or tell the waiting agents they are dropped.');
    if (unresolvedWaits) instructions.push('Check with the owners of the missing items, or re-point those waits.');
    return instructions.join(' ');
  }
  if (rule === 'stale_pending' || rule === 'idle_pending') {
    const instruction = `${startPlanned('each')} If an item is no longer wanted, remove it.`;
    return instruction;
  }
  if (rule === 'stale_wait') {
    return entries.some(({item}) => item?.wait?.on === 'user' && item.wait?.ref == null) ?
      'Check each wait and update its item or set a new ETA; for a user wait with no ask, file an ask so the user receives the question.' :
      'Check each wait and update its item, or set a new ETA.';
  }
  if (rule === 'stale_active') return 'Update each item, or set a new ETA.';
  if (rule === 'unsettled_merged') return 'Score and settle each delivery.';
  if (rule === 'unreviewed_delivery') return 'Review the delivery, then merge and settle it, or reject it.';
  return 'Retire each completed lane.';
}

// The `blocks` dependents that are well-formed enough to name.
function workBlocks(work) {
  return Array.isArray(work.blocks) ? work.blocks.filter(block =>
    block !== null && typeof block === 'object' && typeof block.item_id === 'string') : [];
}

// One delivery waiting for review or settlement, for its owner's list.
function workEntry(rule, agent, work, since, now) {
  const blocks = workBlocks(work);
  const shown = blocks.slice(0, rule === 'unreviewed_delivery' ? UNREVIEWED_BLOCKS_SHOWN : UNSETTLED_BLOCKS_SHOWN).map(block => ({
    item_id: cut(block.item_id, UNSETTLED_ID_BYTES),
    title: cut(typeof block.title === 'string' ? block.title : block.item_id, 200),
  }));
  const data = {kind: 'board_nudge', rule, agent_id: agent, item_id: work.item_id,
    item_title: work.title, since_ms: since, blocks: shown};
  if (blocks.length > shown.length) data.more_blocks = blocks.length - shown.length;
  if (typeof work.campaign_id === 'string') data.campaign_id = work.campaign_id;
  if (Number.isFinite(work.delivered_at_ms)) data.delivered_at_ms = work.delivered_at_ms;
  const text = cut(work.title, 600);
  if (rule === 'unreviewed_delivery') {
    data.delivery = work.delivery;
    const status = work.delivery === 'unmerged' ? 'unmerged' : `not known merged (${work.delivery})`;
    const dependents = blocks.length ?
      `; settling unblocks ${blocks.length} ${blocks.length === 1 ? 'slice' : 'slices'}: ${shown.map(block => JSON.stringify(shortText(block.title))).join(', ')}` +
        (blocks.length > shown.length ? ` and ${blocks.length - shown.length} more` : '') : '';
    const body = `- ${JSON.stringify(shortText(work.title))} (${work.item_id}): delivered ${age(now, since)}, ${status}${dependents}`;
    return bounded({title: `Delivery waiting for review: ${text}`, body, data}, 3600, 7000);
  }
  data.merged_ref = work.merged_ref;
  const condition = `merged into ${shortText(work.merged_ref)}, unsettled ${span(now, since)}` +
    (typeof work.campaign_id === 'string' && blocks.length ?
      `; blocks ${blocks.length} ${blocks.length === 1 ? 'slice' : 'slices'}` : '');
  const body = `- ${JSON.stringify(shortText(work.title ?? work.item_id))} (${work.item_id}): ${condition}`;
  return bounded({title: `Merged, not settled: ${text}`, body, data}, 3600, 7000);
}

// `stale` describes why a lane is stale, for the stale_lane rule only.
function entry(rule, agent, lane, item, since, now, stale) {
  const data = {kind: 'board_nudge', rule, agent_id: agent, lane_id: lane.id,
    lane_title: lane.title, since_ms: since};
  if (item) {
    data.item_id = item.id;
    data.item_text = item.text;
    const current = item;
    data.item_state = current.state;
    if (current.state === 'blocked') {
      data.item_wait = {};
      if (current.wait?.on != null) data.item_wait.on = current.wait.on;
      if (current.wait?.ref != null) data.item_wait.ref = current.wait.ref;
    }
    for (const key of ['eta_ms', 'follow_up', 'note_ref']) {
      if (item[key] !== undefined) data[key] = item[key];
    }
    if (Number.isInteger(item.eta_pushback_count) && item.eta_pushback_count >= 2) {
      data.eta_pushback_count = item.eta_pushback_count;
    }
    if (item.wait?.ref !== undefined) data.ref = item.wait.ref;
    if (item.wait?.ref_terminal_at_ms !== undefined) data.ref_terminal_at_ms = item.wait.ref_terminal_at_ms;
    if (rule === 'wait_ended' && unreadableAsk(item)) data.ref_unreadable = true;
    if (rule === 'item_wait_overdue') {
      data.target_agent_id = otherItemOwner(item.wait.ref);
      if (Number.isFinite(item.wait.target_item?.eta_ms)) data.target_eta_ms = item.wait.target_item.eta_ms;
    }
  }
  if (stale) {
    data.status = lane.status;
    data.reasons = stale.reasons;
    if (stale.reasons.includes('status_unchanged')) data.status_seen_since_ms = stale.statusSince;
    data.open_count = stale.open;
    data.waiting_count = stale.waiting;
  }
  const text = cut(item?.text ?? lane.title, 600);
  let title;
  if (rule === 'wait_ended') {
    title = `Wait ended: ${text}`;
  } else if (rule === 'eta_passed') {
    title = `ETA passed: ${text}`;
  } else if (rule === 'stale_pending' || rule === 'idle_pending') {
    title = `Planned item idle: ${text}`;
  } else if (rule === 'stale_wait') {
    title = `Wait unchanged: ${text}`;
  } else if (rule === 'stale_active') {
    title = `Active item unchanged: ${text}`;
  } else if (rule === 'pushed_back') {
    title = `Date pushed back ${item.eta_pushback_count} times: ${text}`;
  } else if (rule === 'item_wait_overdue') {
    title = `Waits on a late or undated item: ${text}`;
  } else if (rule === 'stale_lane') {
    title = `Stale lane: ${text}`;
  } else {
    title = `Lane complete: ${text}`;
  }
  const laneTitle = shortText(lane.title ?? lane.id);
  const pushbacks = data.eta_pushback_count === undefined || rule === 'pushed_back' ? '' :
    `, date pushed back ${data.eta_pushback_count} times`;
  const condition = item ? itemCondition(rule, item, since, now) + pushbacks :
    stale ? staleLaneCondition(lane, stale, now) : `all items done ${age(now, since)}`;
  const body = !item ?
    `- ${JSON.stringify(laneTitle)}: ${condition}` :
    `- ${JSON.stringify(laneTitle)}: ${JSON.stringify(shortText(item?.text ?? lane.title ?? lane.id))} (${item.id}): ${condition}`;
  return bounded({title, body, data}, 3600, 7000);
}

function staleLaneCondition(lane, stale, now) {
  const parts = [];
  if (stale.reasons.includes('status_unchanged')) {
    parts.push(`status line ${JSON.stringify(shortText(lane.status))} unchanged for ${span(now, stale.statusSince)}`);
  }
  if (stale.reasons.includes('all_waiting')) {
    parts.push(`all ${stale.open} open items wait on others`);
  }
  return parts.join('; ');
}

function peerEntry({peer, missingItemId, since}, now, rule) {
  const {agent_id, lane_title, item_id, text, wait_ref} = peer;
  const waiter = typeof peer.name === 'string' && peer.name !== '' ? peer.name : agent_id;
  if (rule === 'item_wait_overdue') {
    const body = `- ${JSON.stringify(shortText(lane_title))}: ${JSON.stringify(shortText(text))} (${item_id}): ` +
      `${waiter} waits on your item (${wait_ref}), whose ETA passed ${etaTime(now, since)}. ` +
      `set a new ETA, or decline with ref item:${agent_id}/${item_id}`;
    const data = {kind: 'board_nudge', rule, agent_id, lane_title, item_id, item_text: text,
      since_ms: since, eta_ms: since, ref: wait_ref, waiter_name: waiter};
    return bounded({title: `Another agent waits on your late item: ${cut(text, 600)}`,
      body, data}, 3600, 7000);
  }
  const missing = missingItemId !== undefined;
  const noEta = itemWaitNeedsEta(peer);
  const condition = noEta ?
    `${waiter} waits on your item (${wait_ref}), which has no ETA. Set one, or mark it done if it's finished.` : missing ?
    `${waiter} waits on your item ${missingItemId}, which wasn't found on your board. Restore it, or tell ${waiter} it's dropped.` :
    `${waiter} waits on you (item on ${waiter}'s board), ETA passed ${etaTime(now, since)}. ` +
      `Commit with an item of your own, or decline with ref item:${agent_id}/${item_id}.`;
  const body = `- ${JSON.stringify(shortText(lane_title))}: ${JSON.stringify(shortText(text))} (${item_id}): ${condition}`;
  const data = {kind: 'board_nudge', rule: noEta ? ITEM_WAIT_NO_ETA : missing ? MISSING_WAIT_ITEM : 'eta_passed',
    agent_id, lane_title, item_id, item_text: text, since_ms: since, eta_ms: since, ref: wait_ref,
    ...(noEta ? {lane_id: peer.lane_id} : {})};
  return bounded({title: noEta ? `Others wait on your item, and it has no ETA` : `ETA passed: ${cut(text, 600)}`,
    body, data}, 3600, 7000);
}

// Hash the inputs that change what the list shows: edits to item text, lane or
// wait status count, but time passing does not.
function contentFingerprint(rule, entries) {
  // Rewrite an existing missing-item reminder once to replace its old decline
  // wording, without changing its membership or re-waking the agent.
  // Likewise, replace old reminders that told planned items to set a new date.
  const rewordPlanned = rule === 'eta_passed' || rule === 'stale_pending';
  const parts = entries.map(({member, lane, item, work, peer, missingItemId, since, stale}) => peer ?
    JSON.stringify([member, peer.name ?? null, peer.lane_title, peer.text, peer.wait_ref, since,
      ...(itemWaitNeedsEta(peer) ? [ITEM_WAIT_NO_ETA, peer.lane_id] :
        missingItemId === undefined ? [] : [MISSING_WAIT_ITEM])]) : work ?
    JSON.stringify([member, work.title, work.delivery === 'merged' ? work.merged_ref : work.delivery, work.campaign_id ?? null,
      workBlocks(work).map(block => [block.item_id, block.title ?? null]), since]) :
    JSON.stringify([member, lane.id, lane.title, item?.text ?? null, item?.state ?? null,
      item?.eta_ms ?? null, item?.wait?.ref ?? null, since,
      ...(Number.isInteger(item?.eta_pushback_count) && item.eta_pushback_count > 0 ? [item.eta_pushback_count] : []),
      ...(rewordPlanned && item?.state === 'pending' ? ['start_or_block'] : []),
      ...(rule === 'wait_ended' && removedWaitTarget(item) ? ['removed_target'] : []),
      ...(rule === 'wait_ended' && unreadableAsk(item) ? ['unreadable_ask'] : []),
      ...(rule === 'item_wait_overdue' ? [item.wait?.target_item?.eta_ms ?? null, item.eta_source ?? null] : []),
      ...(stale ? [lane.status ?? null, stale.reasons, stale.statusSince, stale.open, stale.waiting] : [])]));
  parts.sort();
  return fnv(parts.join('\n'));
}

function digest(agent, rule, entries, now) {
  const count = entries.length;
  const review = rule === 'unreviewed_delivery';
  const noun = count === 1 ? 'board item' : 'board items';
  const title = entries.some(({peer}) => itemWaitNeedsEta(peer)) ? 'Items others wait on have no ETA.' :
    rule === 'eta_passed' ? `${count} ${noun} ${count === 1 ? 'is' : 'are'} past ${count === 1 ? 'its' : 'their'} ETA.` :
    rule === 'wait_ended' ? `${count} ${noun} with ended waits.` :
    rule === 'stale_wait' ? `${count} ${noun} waiting with no ETA.` :
    rule === 'stale_pending' ? `${count} planned ${noun} idle with no ETA.` :
    rule === 'idle_pending' ? `${count} planned ${noun} untouched for a day.` :
    rule === 'stale_active' ? `${count} stale active ${noun}.` :
    rule === 'pushed_back' ? `${count} ${noun} pushed back ${PUSHBACK_DECISION_AFTER} or more times ${count === 1 ? 'needs' : 'need'} a decision.` :
    rule === 'item_wait_overdue' ? `${count} ${count === 1 ? 'wait' : 'waits'} on late or undated items between you and other agents.` :
    rule === 'stale_lane' ? `${count} stale ${count === 1 ? 'lane' : 'lanes'}.` :
    rule === 'unsettled_merged' ? `${count} merged ${count === 1 ? 'delivery is' : 'deliveries are'} waiting to be settled.` :
    review ? `${count} ${count === 1 ? 'delivery is' : 'deliveries are'} waiting for review.` :
    `${count} completed board ${count === 1 ? 'lane' : 'lanes'}.`;
  const result = {title, body: '', data: {kind: 'board_nudge', rule, agent_id: agent,
    entries: [], total_count: count, more_count: count}};
  const instruction = digestInstruction(rule, entries);
  const lines = [];
  const moreSuffix = review ? ' waiting for review' : rule === 'eta_passed' && entries.some(({peer}) => peer) ?
    '; board(verb="show", waits_on_me=true) lists every wait on you' : '';
  const moreLine = remaining => `and ${remaining} more${moreSuffix}`;
  const size = value => utf8Bytes(JSON.stringify(value));
  const emptyDataBytes = size(result.data);
  const envelopeBytes = size(result) - emptyDataBytes - size('');
  let bodyBytes = utf8Bytes(instruction);
  let bodyJsonBytes = size(instruction) - 2;
  let entryBytes = 0;
  entries.sort((a, b) => (review ? b.since - a.since : a.since - b.since) ||
    (a.member < b.member ? -1 : a.member > b.member ? 1 : 0));
  for (const candidate of entries) {
    if (review && lines.length === UNREVIEWED_DELIVERIES_SHOWN) break;
    const next = candidate.peer ? peerEntry(candidate, now, rule) :
      candidate.work ? workEntry(rule, candidate.agent, candidate.work, candidate.since, now) :
      entry(rule, candidate.agent, candidate.lane, candidate.item, candidate.since, now, candidate.stale);
    const remaining = count - lines.length - 1;
    const suffix = remaining ? `\n${moreLine(remaining)}` : '';
    const separator = 1;
    const nextBodyBytes = bodyBytes + separator + utf8Bytes(next.body);
    const nextBodyJsonBytes = bodyJsonBytes + 2 * separator + size(next.body) - 2;
    const nextEntryBytes = entryBytes + (lines.length ? 1 : 0) + size(next.data);
    const dataBytes = emptyDataBytes + nextEntryBytes + String(remaining).length - String(count).length;
    if (nextBodyBytes + utf8Bytes(suffix) > 4096 || dataBytes > 8192 ||
        envelopeBytes + dataBytes + nextBodyJsonBytes + size(suffix) > 16384) break;
    lines.push(next.body);
    result.data.entries.push(next.data);
    result.data.more_count = remaining;
    bodyBytes = nextBodyBytes;
    bodyJsonBytes = nextBodyJsonBytes;
    entryBytes = nextEntryBytes;
  }
  result.body = count ?
    [instruction, ...lines, ...(result.data.more_count ? [moreLine(result.data.more_count)] : [])].join('\n') :
    'Nothing is outstanding.';
  return result;
}

// Every page of core's list of delivered work that its owner has not settled.
// A page cut short by core's time budget still carries next_cursor, so follow
// the cursor rather than counting items. Any failure fails the whole read: a
// partial list would make missing items look settled.
async function readUnsettled() {
  const items = [];
  const cursors = new Set();
  let cursor = null;
  do {
    const page = await ops.call('prefrontal', 'work.unsettled', cursor === null ? {} : {cursor});
    if (!Array.isArray(page?.items)) throw new Error('work.unsettled reply has no items list');
    items.push(...page.items);
    cursor = page.next_cursor ?? null;
    if (cursor !== null && (typeof cursor !== 'string' || cursors.has(cursor))) {
      throw new Error('work.unsettled repeated or garbled its cursor');
    }
    cursors.add(cursor);
  } while (cursor !== null);
  return items;
}

async function readWaitsOnMe() {
  const items = [];
  const cursors = new Set();
  let cursor = null;
  for (let i = 0; i < WAITS_MAX_PAGES; i++) {
    const page = await ops.call('prefrontal', 'board.waits_on_me', {
      limit: WAITS_PAGE_LIMIT, ...(cursor === null ? {} : {cursor}),
    });
    if (!Array.isArray(page?.items)) throw new Error('board.waits_on_me reply has no items list');
    items.push(...page.items);
    cursor = page.next_cursor ?? null;
    if (cursor === null) return items;
    if (typeof cursor !== 'string' || cursor === '' || cursors.has(cursor)) {
      throw new Error('board.waits_on_me repeated or garbled its cursor');
    }
    cursors.add(cursor);
  }
  throw new Error('board.waits_on_me exceeded its page limit');
}

// Whether a work.unsettled item has the fields this flow relies on. A merged
// item must name its integration ref, which the settle action needs.
function unsettledItem(work) {
  return work !== null && typeof work === 'object' && !Array.isArray(work) &&
    typeof work.item_id === 'string' && work.item_id !== '' &&
    utf8Bytes(work.item_id) <= UNSETTLED_ID_BYTES &&
    typeof work.title === 'string' && typeof work.delivery === 'string' &&
    (work.agent_id === null || (typeof work.agent_id === 'string' && work.agent_id !== '')) &&
    (work.delivery !== 'merged' || (typeof work.merged_ref === 'string' && work.merged_ref !== '' &&
      utf8Bytes(work.merged_ref) <= UNSETTLED_REF_BYTES));
}

async function run() {
  const agent = self.agent_id;
  const now = Date.now();
  const refusals = [];
  function log(message, detail) {
    if (refusals.length < 128) refusals.push({message, ...detail});
  }
  // The approved audience contains just this instance's owner. A paged read
  // returns a small error entry if the board cannot fit in a reply.
  const page = await ops.call('prefrontal', 'board.read', {limit: 1});
  const own = page.boards.find(entry => entry.agent_id === agent);
  if (own?.board == null && own?.error != null) {
    log('board too large to read', {agent, code: own.error.code, size_bytes: own.error.size_bytes});
  }
  const skipped = {lane_blocks: 0, lane_items: 0};
  const lanes = own?.board == null ? [] : boardLanes(own.board, skipped);
  const groups = new Map();

  let replacementUnsupportedLogged = false;
  async function send(item, action) {
    const key = replacementKey(item.data);
    try {
      try {
        await sink.digest(agent, item, action, key === null ? undefined : {replace_key: key});
      } catch (error) {
        // Unsupported replacement is refused before dispatch, so retrying without it cannot duplicate a delivery.
        if (key === null || error.data?.code !== 'digest_replace_key_unsupported') throw error;
        if (!replacementUnsupportedLogged) {
          log('board tidy digest replacement unsupported', {code: error.data.code});
          replacementUnsupportedLogged = true;
        }
        await sink.digest(agent, item, action);
      }
      return true;
    } catch (error) {
      log('board tidy digest refused', {agent, code: error.data?.code ?? String(error)});
      return false;
    }
  }

  let withdrawalUnsupportedLogged = false;
  const withdrawalRefusalsLogged = new Set();
  async function clearList(item) {
    const key = replacementKey(item.data);
    if (key === null) return send(item, 'silent');
    try {
      await sink.digest.withdraw(agent, {replace_key: key});
      return true;
    } catch (error) {
      const code = error?.data?.code ?? String(error);
      if (code === 'digest_withdraw_unsupported') {
        if (!withdrawalUnsupportedLogged) {
          log('board tidy digest withdrawal unsupported', {code});
          withdrawalUnsupportedLogged = true;
        }
      } else if (!withdrawalRefusalsLogged.has(code)) {
        log('board tidy digest withdrawal refused', {agent, code});
        withdrawalRefusalsLogged.add(code);
      }
      return send(item, 'silent');
    }
  }

  function collect(rule, since, {lane, item, work, peer, missingItemId, stale}) {
    if (!groups.has(rule)) groups.set(rule, new Map());
    const member = JSON.stringify([peer?.agent_id ?? agent, peer?.item_id ?? work?.item_id ?? item?.id ?? lane.id]);
    // Delay rendering until the group's complete membership fits in KV (64 KiB).
    // digest() renders candidates only until the first one exceeds its size limits.
    groups.get(rule).set(member, {agent, lane, item, work, peer, missingItemId, stale, since, member});
  }

  function check(rule, lane, item, condition, since, firstDelay) {
    if (!condition || now < since + firstDelay) return;
    collect(rule, since, {lane, item});
  }

  // An active item untouched this long, while its owner has been working,
  // is probably stalled.
  const STALE_ACTIVE_AFTER = 3 * HOUR;
  // When this flow first saw each live lane's current status text: [lane id,
  // status hash, first-seen ms]. Lanes missing from the board (retired or
  // removed) are forgotten. An unreadable board leaves the memory alone.
  const statusBefore = new Map();
  let storedStatus;
  const statusSeen = own?.board == null ? null : new Map();
  if (statusSeen !== null) {
    storedStatus = await kv.get(LANE_STATUS_KEY);
    for (const kept of Array.isArray(storedStatus) ? storedStatus : []) {
      if (Array.isArray(kept) && typeof kept[0] === 'string' && typeof kept[1] === 'string' &&
          Number.isFinite(kept[2])) statusBefore.set(kept[0], kept);
    }
  }
  function laneStatusSeen(id, status) {
    const hash = fnv(status);
    const kept = statusBefore.get(id);
    const since = kept && kept[1] === hash ? kept[2] : now;
    statusSeen?.set(id, [id, hash, since]);
    return since;
  }
  {
    const staleCandidate = lanes.some(lane => lane.items.some(item =>
      item.state === 'active' && Number.isFinite(item.changed_at_ms) && now - item.changed_at_ms >= STALE_ACTIVE_AFTER));
    let activity;
    if (staleCandidate) {
      try {
        const group = (await facts(agent, {fields: ['activity']})).activity;
        // primary_turn_end_at is stored by core and survives its restarts;
        // last_activity_at lives only in core's memory, so it is unknown after a
        // restart until core observes the head again. Use the later known value.
        activity = [group?.primary_turn_end_at, group?.last_activity_at]
          .filter(fact => fact?.status === 'ok' && Number.isFinite(fact.value))
          .reduce((latest, fact) => (latest && latest.value >= fact.value ? latest : fact), undefined);
      } catch (error) {
        log('board tidy activity unavailable', {agent, code: error.data?.code ?? String(error)});
      }
    }
    for (const lane of lanes) {
      if (lane.status === 'retired') continue;
      for (const item of lane.items) {
        // An open ask already reaches the person and owns the wait's timing;
        // no overdue or stale-item reminder can help its blocked owner. An ask
        // the owner can't open is the exception: it counts as an ended wait.
        if (item.state === 'blocked' && item.wait?.ref_state !== 'terminal' && !unreadableAsk(item) &&
            typeof item.wait?.ref === 'string' && item.wait.ref.startsWith('ask:')) continue;
        // An item still blocked on a wait that has ended is the owner's to move,
        // even when it changed after the end or the wait was set on something
        // already finished. The 30 minutes count from the later of the end and
        // the item's last change, so an owner mid-update isn't nudged.
        const terminal = waitEndedAt(item);
        check('wait_ended', lane, item,
          item.state === 'blocked' && Number.isFinite(terminal) &&
            now >= Math.max(terminal, Number.isFinite(item.changed_at_ms) ? item.changed_at_ms : terminal) + 30 * MINUTE,
          terminal, 0);
        // A wait-derived date belongs to the target, and wait_ended covers
        // terminal item waits. If the target cannot be found, the effective ETA
        // instead limits how long the owner should wait before checking the ref.
        // An item whose date was pushed back too often gets the decision
        // reminder instead, which a new date doesn't clear.
        check('eta_passed', lane, item,
          item.state !== 'done' && Number.isFinite(item.eta_ms) && !needsDecision(item) &&
            item.eta_source !== 'wait' && (unresolvedItemWait(item) || !etaBelongsToWait(item.wait)),
          item.eta_ms, 0);
        const pushedSince = Number.isFinite(item.changed_at_ms) ? item.changed_at_ms : lane.updated_at_ms;
        check('pushed_back', lane, item, needsDecision(item) && Number.isFinite(pushedSince), pushedSince, 0);
        // A wait on another agent's item is checked on that item's board too;
        // this side asks the waiter to confirm the wait still holds.
        const overdueSince = itemWaitOverdueSince(item, agent, now);
        check('item_wait_overdue', lane, item, overdueSince !== undefined, overdueSince, 0);
        // A blocked item whose wait has not changed for a day, with no ETA to
        // bound it, may be waiting on something that went silent (a worker that
        // never finished, a peer that never answered). Ended or declined waits
        // are covered by wait_ended; an ETA hands the item to eta_passed. A wait
        // on an ask is the user's to answer: the owner can't move it and the ask
        // already reaches the user, so it is left out. A wait on a live flow is
        // left out too: the flow is the item's date (a reminder for next week,
        // say), and the board caps ETAs at 6 hours, so no ETA could stand in for
        // it. If the flow ends without resolving the wait, wait_ended catches it.
        // A wait on another board item follows that item, which these rules check
        // on its own; only the end of such a chain can be stale. When the item it
        // waits on is done or its lane retired, wait_ended catches it.
        const waitSince = Math.max(
          Number.isFinite(item.wait?.since_ms) ? item.wait.since_ms : -Infinity,
          Number.isFinite(item.changed_at_ms) ? item.changed_at_ms : -Infinity);
        check('stale_wait', lane, item,
          item.state === 'blocked' && !Number.isFinite(item.eta_ms) &&
            item.wait?.ref_state !== 'terminal' && item.wait?.declined_by == null &&
            !(typeof item.wait?.ref === 'string' &&
              (item.wait.ref.startsWith('ask:') || item.wait.ref.startsWith('flow:') ||
                item.wait.ref.startsWith('item:'))) &&
            Number.isFinite(waitSince),
          waitSince, 24 * HOUR);
        // Moving the date is not progress on a planned item. Older board
        // replies only report the time of the last change of any kind.
        const pendingSince = item.content_changed_at_ms ?? item.changed_at_ms;
        const planned = item.state === 'pending' && Number.isFinite(pendingSince);
        check('stale_pending', lane, item,
          planned && !Number.isFinite(item.eta_ms), pendingSince, 6 * HOUR);
        check('idle_pending', lane, item,
          planned && Number.isFinite(item.eta_ms) && item.eta_ms > now, pendingSince, 24 * HOUR);
        check('stale_active', lane, item,
          item.state === 'active' && Number.isFinite(item.changed_at_ms) &&
            activity?.status === 'ok' && Number.isFinite(activity.value) && activity.value > item.changed_at_ms,
          item.changed_at_ms, STALE_ACTIVE_AFTER);
      }
      const newest = Math.max(...lane.items.map(item => item.changed_at_ms ?? lane.updated_at_ms));
      const allDone = lane.items.length > 0 && lane.items.every(item => item.state === 'done');
      check('lane_done', lane, null, allDone && Number.isFinite(newest), newest, 30 * MINUTE);
      const status = typeof lane.status === 'string' ? lane.status : '';
      const statusSince = laneStatusSeen(lane.id, status);
      // A completed lane already gets the retire reminder above.
      if (allDone) continue;
      const open = lane.items.filter(item => item.state !== 'done');
      // A wait on the agent's own item is its own work, not someone else's, and
      // an ended wait is the agent's turn to move.
      const waiting = open.filter(item => item.state === 'blocked' && waitEndedAt(item) === undefined &&
        !(typeof item.wait?.ref === 'string' && item.wait.ref.startsWith(`item:${agent}/`)));
      const reasons = [];
      if (now >= statusSince + STALE_LANE_AFTER) reasons.push('status_unchanged');
      if (open.length > 0 && waiting.length === open.length) reasons.push('all_waiting');
      if (reasons.length) {
        collect('stale_lane', reasons.includes('status_unchanged') ? statusSince : newest,
          {lane, stale: {reasons, statusSince, open: open.length, waiting: waiting.length}});
      }
    }
  }
  if (statusSeen !== null) {
    const next = [...statusSeen.values()].sort((a, b) => (a[0] < b[0] ? -1 : a[0] > b[0] ? 1 : 0));
    if (JSON.stringify(next) !== JSON.stringify(storedStatus ?? [])) {
      try {
        if (next.length) await kv.set(LANE_STATUS_KEY, next);
        else await kv.delete(LANE_STATUS_KEY);
      } catch (error) {
        if (error.data?.code !== 'kv_limit') throw error;
        log('board tidy memory refused', {rule: 'stale_lane', code: error.data.code});
      }
    }
  }

  // An existing item's due time already has its own reminder. Surface inbound
  // item waits separately only for missing targets or targets without a due time.
  // Retired lanes are absent from board.read; waits_on_me still marks their
  // existing terminal targets, but not dropped items.
  const ownItems = new Map();
  for (const lane of lanes) for (const item of lane.items) ownItems.set(item.id, item);
  const ownItemPrefix = `item:${agent}/`;
  let waitsError = null;
  try {
    for (const peer of await readWaitsOnMe()) {
      if (typeof peer?.agent_id !== 'string' || !peer.agent_id || peer.agent_id === agent ||
          typeof peer.item_id !== 'string' || !peer.item_id ||
          typeof peer.lane_title !== 'string' || typeof peer.text !== 'string' ||
          typeof peer.wait_ref !== 'string' || !Number.isFinite(peer.eta_ms) || peer.eta_ms > now) continue;
      const targetItemId = peer.wait_ref.startsWith(ownItemPrefix) ?
        peer.wait_ref.slice(ownItemPrefix.length) : undefined;
      if (itemWaitNeedsEta(peer)) {
        if (!targetItemId || typeof peer.lane_id !== 'string' || !peer.lane_id) continue;
        collect('eta_passed', peer.eta_ms, {peer});
      } else if (peer.ref_state !== 'terminal' && !ownItems.has(targetItemId)) {
        collect('eta_passed', peer.eta_ms, {peer, missingItemId: targetItemId});
      } else if (peer.ref_state !== 'terminal') {
        // Another agent waits on an unfinished item of ours whose own date has
        // passed: that agent's plan hangs on a new date or a decline.
        const target = ownItems.get(targetItemId);
        if (target.state !== 'done' && Number.isFinite(target.eta_ms) && target.eta_ms <= now) {
          collect('item_wait_overdue', target.eta_ms, {peer});
        }
      }
    }
  } catch (error) {
    waitsError = error.data?.code ?? String(error);
    log('board tidy waits on me read failed', {code: waitsError});
  }

  // Deliveries awaiting review or settlement block the campaign slices
  // waiting on them. A failed read is logged and leaves both rules' lists and
  // memory as they were, so the other rules still run and nothing is cleared
  // on missing data.
  const unsettled = {scanned: 0, unowned: 0, malformed: 0, error: null};
  let works = null;
  try {
    works = await readUnsettled();
  } catch (error) {
    unsettled.error = error.data?.code ?? String(error);
    log('board tidy unsettled read failed', {code: unsettled.error});
  }
  if (works !== null) {
    unsettled.scanned = works.length;
    const stored = await kv.get(UNSETTLED_SEEN_KEY);
    const before = new Map((Array.isArray(stored) ? stored : []).filter(pair =>
      Array.isArray(pair) && typeof pair[0] === 'string' && Number.isFinite(pair[1])));
    const seen = new Map();
    const fresh = [];
    const merged = new Map();
    for (const work of works) {
      if (!unsettledItem(work)) {
        unsettled.malformed++;
        continue;
      }
      if (work.agent_id !== null && work.agent_id !== agent) continue;
      if (work.agent_id === null) unsettled.unowned++;
      if (work.delivery !== 'merged' && work.agent_id !== null) {
        if (!Number.isFinite(work.delivered_at_ms)) unsettled.malformed++;
        else if (now - work.delivered_at_ms >= UNREVIEWED_DELAY) {
          collect('unreviewed_delivery', work.delivered_at_ms, {work});
        }
      }
      const kept = before.get(work.item_id);
      // Only `unmerged` and `none` say the delivery is not merged, so only
      // they restart its clock. `unknown` and `error` mean core had no Git
      // facts, and a missing owner says nothing about the merge: both keep
      // the recorded merged time. The review rule uses delivery time instead.
      if (work.delivery === 'unmerged' || work.delivery === 'none') continue;
      if (work.delivery !== 'merged' || work.agent_id === null) {
        if (kept !== undefined) seen.set(work.item_id, kept);
        continue;
      }
      if (kept !== undefined) seen.set(work.item_id, kept);
      else fresh.push(work.item_id);
      merged.set(work.item_id, work);
    }
    // Items already remembered keep their place; new ones fill what is left.
    let full = false;
    for (const id of fresh) {
      if (seen.has(id)) continue;
      if (seen.size >= UNSETTLED_SEEN_CAP) {
        full = true;
        continue;
      }
      seen.set(id, now);
    }
    if (full) log('board tidy unsettled memory full', {cap: UNSETTLED_SEEN_CAP});
    for (const [id, work] of merged) {
      const since = seen.get(id);
      if (since === undefined || now < since + UNSETTLED_DELAY) continue;
      collect('unsettled_merged', since, {work});
    }
    // Items that left the list are forgotten; write only when memory changed.
    const next = [...seen].sort((a, b) => (a[0] < b[0] ? -1 : a[0] > b[0] ? 1 : 0));
    if (JSON.stringify(next) !== JSON.stringify(stored ?? [])) {
      try {
        if (next.length) await kv.set(UNSETTLED_SEEN_KEY, next);
        else await kv.delete(UNSETTLED_SEEN_KEY);
      } catch (error) {
        if (error.data?.code !== 'kv_limit') throw error;
        log('board tidy memory refused', {rule: 'unsettled_merged', code: error.data.code});
      }
    }
  }
  // Leave lists backed by an incomplete read alone: missing pages do not
  // show that previous members were resolved. Other rules can still run.
  for (const rule of RULES) {
    if (works === null && (rule === 'unsettled_merged' || rule === 'unreviewed_delivery')) continue;
    if (waitsError !== null && (rule === 'eta_passed' || rule === 'item_wait_overdue')) continue;
    const key = `nudge:${rule}`;
    const entries = groups.get(rule);
    try {
      const previous = await kv.get(key);
      const review = rule === 'unreviewed_delivery';
      const lastWake = review ? previous?.last_wake_ms : undefined;
      const coolingDown = Number.isFinite(lastWake) && now - lastWake < UNREVIEWED_WAKE_COOLDOWN;
      if (!entries) {
        if (!previous) continue;
        const hadMembers = !review || previous.members?.length > 0;
        if (hadMembers) {
          // Clear the pending digest without waking the owner.
          await clearList(digest(agent, rule, []));
        }
        // Keep the wake timestamp so refilling an empty review list cannot
        // bypass the cooldown.
        if (coolingDown) {
          if (hadMembers) await kv.set(key, {members: [], last_wake_ms: lastWake});
        } else {
          await kv.delete(key);
        }
        continue;
      }
      // A silent replacement can demote a pending wake. Leave the digest and
      // its recorded members alone until the cooldown ends.
      if (coolingDown) continue;
      const members = [...entries.keys()].sort();
      const previousMembers = new Set(previous?.members ?? []);
      const joined = members.some(member => !previousMembers.has(member));
      const items = [...entries.values()];
      // Only the no-ETA item waits make the shared ETA digest repeat.
      const clock = rule === 'eta_passed' && !items.some(({peer}) => itemWaitNeedsEta(peer)) ?
        undefined : REPEAT_CLOCKS[rule];
      const lastRepeatWake = clock && previous?.[clock.field];
      const repeat = clock &&
        (!Number.isFinite(lastRepeatWake) || now >= lastRepeatWake + clock.interval);
      const action = joined || repeat ? 'wake' : 'silent';
      const fingerprint = contentFingerprint(rule, items);
      // Write only when the list changed. Rewriting an unchanged list every
      // five minutes replaced a still-undelivered wake with a silent update.
      if (action === 'silent' && members.length === previousMembers.size && previous?.fingerprint === fingerprint) continue;
      const value = {members, fingerprint};
      if (clock) value[clock.field] = action === 'wake' ? now : lastRepeatWake;
      if (review && (action === 'wake' || Number.isFinite(lastWake))) {
        value.last_wake_ms = action === 'wake' ? now : lastWake;
      }
      // Never save partial membership: omitted members would look new on every scan.
      if (utf8Bytes(JSON.stringify(value)) > 65536) {
        log('board tidy membership too large', {agent, rule});
        continue;
      }
      // Reserve memory before delivery so exhausted KV cannot create repeated wakes.
      await kv.set(key, value);
      if (!await send(digest(agent, rule, items, now), action)) {
        if (previous) await kv.set(key, previous);
        else await kv.delete(key);
      }
    } catch (error) {
      if (error.data?.code !== 'kv_limit') throw error;
      log('board tidy memory refused', {agent, rule, code: error.data?.code});
    }
  }
  return {boards_scanned: own?.board == null ? 0 : 1, refusals, waits_on_me_read_error: waitsError,
    skipped_lane_blocks: skipped.lane_blocks,
    skipped_lane_items: skipped.lane_items, unsettled_scanned: unsettled.scanned,
    unsettled_read_error: unsettled.error, skipped_unsettled_unowned: unsettled.unowned,
    skipped_unsettled_items: unsettled.malformed};
}

return await run();
