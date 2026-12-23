// BEGIN boundedDigest: this copy is kept in step with the other templates by
// the template_digest_helpers_are_identical test.
function boundedDigest(title, observed, links = []) {
  // Native regexp scanning skips ASCII without running JavaScript per character.
  const utf8Bytes = text => text.replace(/[\u0080-\u07ff]|[\ud800-\udbff][\udc00-\udfff]|[\u0800-\uffff]/g,
    ch => ch.length === 2 ? 'xxxx' : ch.charCodeAt(0) <= 0x7ff ? 'xx' : 'xxx').length;
  const size = value => utf8Bytes(JSON.stringify(value));
  const values = { ...params };
  delete values.note;
  const data = { params: values, observed: { ...observed } };
  const item = {
    title: Array.from(title).slice(0, 199).join(''),
    body: params.note,
    data,
    links: links.filter(link => link.kind === 'url' &&
      typeof link.url === 'string' && /^https:\/\/[A-Za-z0-9.-]+(?:[/?#]|$)/.test(link.url)),
  };
  // Serialize data and the complete digest once. Track field-size deltas below;
  // mark() adds marker bytes, and removing a link also removes its array comma.
  let dataBytes = size(data);
  let itemBytes = size(item);
  const mark = (field, text) => {
    if (data.truncated?.[field] != null) return;
    let added = 0;
    if (!data.truncated) {
      data.truncated = {};
      added += ',"truncated":{}'.length;
    }
    const marker = { original_bytes: utf8Bytes(text) };
    added += size({ [field]: marker }) - 2 + (Object.keys(data.truncated).length ? 1 : 0);
    data.truncated[field] = marker;
    dataBytes += added;
    itemBytes += added;
  };
  // Never shorten the note. Drop oversized links before reducing metadata;
  // a shortened URL would no longer identify the observed item reliably.
  while (item.links.length && itemBytes > 16384) {
    const link = item.links.pop();
    itemBytes -= size(link) + (item.links.length ? 1 : 0);
    mark('link_url', link.url);
  }
  if (dataBytes > 8192 || itemBytes > 16384) {
    const fields = [];
    for (const group of ['params', 'observed']) {
      for (const key of Object.keys(data[group])) {
        const text = data[group][key];
        if (typeof text === 'string' && text.length) fields.push({ group, key, text, bytes: size(text) });
      }
    }
    while (dataBytes > 8192 || itemBytes > 16384) {
      let longest;
      for (const field of fields) {
        if (field.text.length && (!longest || field.bytes > longest.bytes)) longest = field;
      }
      if (!longest) throw new Error('Digest metadata cannot fit');
      const { group, key, text } = longest;
      mark(`${group}.${key}`, text);
      const chars = Array.from(text);
      const shortened = chars.slice(0, Math.floor(chars.length / 2)).join('');
      const next = size(shortened);
      data[group][key] = shortened;
      dataBytes += next - longest.bytes;
      itemBytes += next - longest.bytes;
      longest.text = shortened;
      longest.bytes = next;
    }
  }
  return item;
}

async function finishWatch(title, observed, links = []) {
  const item = boundedDigest(title, observed, links);
  for (const call of [() => sink.digest(self.agent_id, item, 'wake'), () => instance.end()]) {
    try {
      await call();
    } catch (error) {
      if (error.data?.code !== 'captured') throw error;
    }
  }
}
// END boundedDigest

const watch = {
  repository: params.repo,
  kind: params.kind === 'pr' ? 'pull_request' : params.kind,
  ...(params.kind === 'release' ? {} : { number: params.number }),
};

async function finishResolvedWatch(title, observed, links = [], outcome = 'met', note = title, body) {
  if (trigger?.event) {
    try { await ops.call('plexus', 'github_watch', { action: 'end', ...watch }); } catch {}
  }
  // Deliver the observation before sink.wait.resolve(), which might never settle.
  const item = boundedDigest(title, observed, links);
  if (body !== undefined) item.body = body;
  let finishError;
  for (const call of [
    () => sink.digest(self.agent_id, item, 'wake'),
    async () => { try { await sink.wait.resolve(outcome, note); } catch {} },
    () => instance.end(),
  ]) {
    try {
      await call();
    } catch (error) {
      if (error?.data?.code === 'captured') continue;
      if (body === undefined) throw error;
      // End the instance after failed registration even if the digest is refused.
      finishError ??= error;
    }
  }
  if (finishError) throw finishError;
}

if (params.kind === 'issue' && params.state === 'merged') {
  await finishResolvedWatch('GitHub watch stopped: issues cannot merge', { reason: 'issue_cannot_merge' }, [], 'failed', 'An issue cannot satisfy a merged-state watch.');
  return;
}
if (!/^[A-Za-z0-9_.-]+\/[A-Za-z0-9_.-]+$/.test(params.repo)) {
  await finishResolvedWatch('GitHub watch stopped: misconfigured repository name', { reason: 'invalid_repo' }, [], 'failed', 'The repository name cannot match a GitHub event.');
  return;
}

if (trigger?.kind === 'created') {
  const lifetimeMs = trigger.expires_at_ms - Date.now();
  let code;
  try {
    const reply = await ops.call('plexus', 'github_watch', {
      action: 'ensure', ...watch, expires_at_ms: trigger.expires_at_ms,
    });
    if (!reply?.error && (reply?.result?.watch === 'existing' || reply?.result?.watch === 'outside')) return;
    code = reply?.error?.code;
  } catch (error) {
    code = error?.data?.code ?? error?.data?.error?.code;
  }
  if (typeof code !== 'string' || !/^[a-z0-9_]{1,80}$/.test(code)) code = 'unexpected_reply';
  let message;
  switch (code) {
    case 'invalid_request':
      if (lifetimeMs > 30 * 24 * 60 * 60 * 1000) {
        message = 'Plexus can watch an outside repository for at most 30 days. Start the watch again with expires_in of 30 days or less.';
      } else {
        message = 'Plexus rejected the watch request. Check the repository, item and expiry before starting the watch again.';
      }
      break;
    case 'repository_not_public':
      message = `Plexus could not confirm that ${params.repo} is public. Start the watch again in a public repository.`;
      break;
    case 'item_not_found':
      message = `Plexus could not find the GitHub item in ${params.repo}. Check the item and start the watch again.`;
      break;
    case 'outside_watch_limit':
      message = 'Plexus reached its limit for outside GitHub watches. End an outside watch or wait for one to expire, then start your watch again.';
      break;
    default:
      message = `Plexus couldn't start watching ${params.repo} right now (${code}). Start the watch again later.`;
  }
  await finishResolvedWatch('GitHub watch could not start', { reason: code }, [], 'failed', message, message);
  return;
}

const event = trigger?.event;
const names = { pr: 'github_pr_changed', issue: 'github_issue_changed', release: 'github_release_published' };
if (!event || event.module !== 'plexus' || ![1, 2].includes(event.version) || event.name !== names[params.kind]) return;
// V1 stores raw GitHub items without a repository field. V2 also names the
// repository and item kind in the verified body, so check both there too.
if (typeof event.headers?.repo !== 'string' || event.headers.repo.toLowerCase() !== params.repo.toLowerCase()) return;
const body = event.body;
if (!body || typeof body !== 'object' || Array.isArray(body)) return;
if (event.version === 2 && (body.kind !== watch.kind ||
    typeof body.repo !== 'string' || body.repo.toLowerCase() !== params.repo.toLowerCase())) return;
if (params.kind !== 'release' && body.number !== params.number) return;
const merged = body.merged === true || body.merged_at != null;
const closed = body.state === 'closed';
if (params.kind !== 'release') {
  if (params.state === 'merged' && !merged) return;
  if (params.state === 'closed' && !closed) return;
}

const observed = { event: event.name };
for (const key of ['id', 'number', 'state', 'title', 'updated_at', 'tag_name', 'name', 'published_at']) {
  const value = body[key];
  if (typeof value === 'string' || (typeof value === 'number' && Number.isSafeInteger(value))) observed[key] = value;
}
if (params.kind === 'pr') observed.merged = merged;
const happened = params.kind === 'release' ? 'release published' :
  params.state === 'any_change' ? `${params.kind === 'pr' ? 'PR' : 'issue'} changed` :
  `${params.kind === 'pr' ? 'PR' : 'issue'} ${params.state}`;
const url = event.version === 2 ? body.url : body.html_url;
await finishResolvedWatch(`GitHub ${happened}`, observed,
  typeof url === 'string' ? [{ kind: 'url', url }] : []);
