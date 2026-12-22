import { suite, test, after } from 'node:test';
import { ok, deepStrictEqual } from 'node:assert';
import { join } from 'node:path';
import { setTimeout as sleep } from 'node:timers/promises';
import { getNextAvailableLoopbackAddress, killHarper, startHarper } from '@harperfast/integration-testing';
import { logMark, readLog, readLogSince, sendOperation, waitForCondition } from '../cluster/clusterShared.mjs';
import {
	DATABASE,
	assertRestoredFromSnapshot,
	cloneOptions,
	copyStartLine,
	nodeConfig,
	put,
	remove,
	rows,
	startCloneContext,
	startSeededLeader,
	teardownStarted,
	waitForAvailable,
	waitForLogLine,
	waitForSameRows,
	withAdminAuthorization,
} from './snapshotShared.mjs';

process.env.HARPER_INTEGRATION_TEST_INSTALL_SCRIPT = join(
	import.meta.dirname,
	'..',
	'..',
	'..',
	'dist',
	'pro',
	'bin',
	'harper.js'
);

// a database records its first origin-closed floor on a 5s tick, and one without a floor is copied
const FIRST_FLOOR_MS = 12_000;
const HOLD_MS = 90_000;
const RESTORED = `Restored database '${DATABASE}' from the leader's snapshot`;

/** The time a log line was written, from its leading ISO timestamp. */
function lineTime(log, text) {
	const index = log.indexOf(text);
	ok(index >= 0, `no log line holds: ${text}`);
	const start = log.lastIndexOf('\n', index) + 1;
	const time = Date.parse(log.slice(start, start + 24));
	ok(Number.isFinite(time), `no timestamp on log line: ${log.slice(start, start + 120)}`);
	return time;
}

/**
 * A leader and a member that agree on the seed, then rows only the member holds: the leader was down while the
 * member took them, and the member stopped before the leader came back. The member joined by snapshot and had
 * written nothing before, so the leader holds no position for it, and on its next start the member, whose restart
 * lost the proof that its log is its whole history, sends the leader a base copy.
 */
async function startLeaderBehindItsMember(ctx, expected, started, { leaderEnv = {}, copyTimeoutMs = 60_000 } = {}) {
	const leaderCtx = { name: ctx.name, harper: await startSeededLeader(ctx, expected) };
	started.push(leaderCtx);
	await sleep(FIRST_FLOOR_MS);
	const memberCtx = await startCloneContext(ctx, leaderCtx.harper);
	started.push(memberCtx);
	await waitForAvailable(memberCtx.harper);
	await assertRestoredFromSnapshot(memberCtx.harper, leaderCtx.harper);
	await waitForSameRows([leaderCtx.harper, memberCtx.harper], expected, 'the leader and the member to agree');
	await sleep(FIRST_FLOOR_MS);

	const leaderHostname = leaderCtx.harper.hostname;
	await killHarper(leaderCtx);
	const added = Array.from({ length: 500 }, (_, i) => ({ id: `member-new-${i}`, value: `member-new-${i}` }));
	const updated = Array.from({ length: 100 }, (_, i) => ({ id: `seed-${i * 10}`, value: `member-updated-${i}` }));
	await put(memberCtx.harper, added);
	await put(memberCtx.harper, updated);
	// the copy sends the end of the member's log again, which the leader logs: the updates must not be that entry
	const last = [{ id: 'member-last', value: 'member-last' }];
	await put(memberCtx.harper, last);
	await sleep(FIRST_FLOOR_MS / 2);
	await killHarper(memberCtx);

	await startHarper(leaderCtx, {
		config: nodeConfig(leaderHostname),
		env: { HARPER_NO_FLUSH_ON_EXIT: true, ...leaderEnv },
	});
	const leader = withAdminAuthorization(leaderCtx.harper);
	deepStrictEqual(await rows(leader), expected, 'the leader restarted with only the seed');
	for (const { id, value } of [...added, ...updated, ...last]) expected.set(id, value);
	await sleep(FIRST_FLOOR_MS);

	/** Starts the member, which copies into the leader; resolves when that copy began, once the leader holds its rows. */
	const copyIntoLeader = async () => {
		const mark = await logMark(memberCtx.harper);
		await startHarper(memberCtx, {
			config: nodeConfig(memberCtx.harper.hostname),
			env: { HARPER_NO_FLUSH_ON_EXIT: true },
		});
		const line = copyStartLine(leader);
		const log = await waitForCondition(
			async () => {
				const text = await readLogSince(memberCtx.harper, mark);
				return text.includes(line) && text;
			},
			{ timeoutMs: 60_000, pollMs: 100, description: 'the member to begin a base copy into the leader' }
		);
		await waitForSameRows([leader], expected, "the leader to hold the member's rows", copyTimeoutMs);
		return lineTime(log, line);
	};
	/** The member is gone for good, so its rows can only reach a joiner through the leader. */
	const removeMember = async () => {
		const { hostname } = memberCtx.harper;
		await killHarper(memberCtx);
		await sendOperation(leader, { operation: 'remove_node', hostname, force: true });
		const left = await sendOperation(leader, {
			operation: 'search_by_value',
			database: 'system',
			table: 'hdb_nodes',
			search_attribute: 'name',
			search_value: '*',
			get_attributes: ['name'],
		});
		ok(!left.some(({ name }) => name === hostname), JSON.stringify(left));
	};
	return { leader, copyIntoLeader, removeMember };
}

async function startHeldJoiner(ctx, leader, started, holdMs) {
	const hostname = await getNextAvailableLoopbackAddress();
	const joinerCtx = { name: ctx.name, harper: { hostname } };
	await startHarper(
		joinerCtx,
		await cloneOptions(leader, hostname, { env: { CLONE_SIMULATE_AFTER_SNAPSHOT_DELAY_MS: holdMs } })
	);
	started.push(joinerCtx);
	await waitForLogLine(joinerCtx.harper, RESTORED, undefined, 60_000);
	return { joinerCtx, restoredAt: lineTime(await readLog(joinerCtx.harper), RESTORED) };
}

const copyReason = (joiner) =>
	`Peer ${joiner.hostname} requested replication of database ${DATABASE} from its snapshot join`;
const count = (text, part) => text.split(part).length - 1;

/** Writes made on the leader after the join reach the joiner, so the route is live and only history could be missing. */
async function assertLiveWritesReach(leader, joiner, expected) {
	await put(leader, [{ id: 'after-join', value: 'from-leader' }]);
	expected.set('after-join', 'from-leader');
	await remove(leader, ['seed-5']);
	expected.delete('seed-5');
	await waitForSameRows([leader, joiner], expected, 'the joiner to follow the leader');
}

suite(
	'Clone Node - a base copy into the leader after the snapshot reaches the joiner (harper#5204)',
	{ timeout: 900_000 },
	(ctx) => {
		const expected = new Map();
		const started = [];

		after(() => teardownStarted(started));

		test('a joiner whose snapshot predates the copy is copied to, and holds what the leader holds', async () => {
			const { leader, copyIntoLeader, removeMember } = await startLeaderBehindItsMember(ctx, expected, started);
			const { joinerCtx, restoredAt } = await startHeldJoiner(ctx, leader, started, HOLD_MS);
			const joiner = joinerCtx.harper;
			ok(!(await rows(leader)).has('member-new-0'), "the leader lacked the member's rows at the snapshot");
			await remove(leader, ['seed-7']);
			expected.delete('seed-7');

			const mark = await logMark(leader);
			const copyBeganAt = await copyIntoLeader();
			await removeMember();
			ok(copyBeganAt > restoredAt, 'the copy into the leader began after the joiner restored the snapshot');
			const margin = restoredAt + HOLD_MS - Date.now();
			ok(margin > 2_000, `the copy must settle before the joiner joins the leader, with ${margin}ms left`);

			await waitForAvailable(joiner, 240_000);
			await waitForSameRows([leader, joiner], expected, 'the joiner to hold what the leader holds', 60_000);
			const leaderLog = await readLogSince(leader, mark);
			ok(
				leaderLog.includes(`${copyReason(joiner)}, and this node began receiving a base copy after that snapshot`),
				`the leader did not say why it copied to the joiner: ${leaderLog.slice(-4000)}`
			);
			ok(leaderLog.includes(copyStartLine(joiner)), 'the leader sent the joiner a base copy');
			// the leader has written nothing since before the snapshot, so its copy ended at an older position than
			// the joiner's: a joiner still on its join start would be copied to again on every reconnect
			await killHarper(joinerCtx);
			await startHarper(joinerCtx, {
				config: nodeConfig(joiner.hostname),
				env: { HARPER_NO_FLUSH_ON_EXIT: true },
			});
			await waitForAvailable(joinerCtx.harper);
			await assertLiveWritesReach(leader, joinerCtx.harper, expected);
			deepStrictEqual(count(await readLogSince(leader, mark), copyStartLine(joiner)), 1, 'one base copy to the joiner');
		});
	}
);
