import { assert, test } from "vitest";
import { makeSeededRandom } from "../../common/random.ts";
import { isCollegeGid, isSchoolTid } from "../../common/college.ts";
import { connectLeague, idb } from "../../worker/db/index.ts";
import Cache from "../../worker/db/Cache.ts";
import { changeTracker } from "../../worker/db/changeTracker.ts";
import { league } from "../../worker/core/index.ts";
import { g, helpers } from "../../worker/util/index.ts";
import {
	captureChangeset,
	DEVICE_LOCAL_GAME_ATTRIBUTES,
	type SyncChange,
} from "../../worker/core/sync/changeset.ts";
import {
	decompressSerialized,
	deserializeChangeset,
} from "../../worker/core/sync/serialize.ts";
import {
	firstPart,
	queuePieces,
} from "../../worker/core/sync/v2/payloadParts.ts";
import { applyVersionedChangeset } from "../../worker/core/sync/v2/applyVersion.ts";
import { setAfterActionHook } from "../../worker/core/sync/afterActionHook.ts";
import { conditions } from "./proCollegeRun.ts";

// COLLEGE HISTORY ON A COPY OF A LEAGUE FILE (collegeLevel/history.ts),
// skipped without one. Env: HIST_FILE league .json.gz, HIST_OUT dir, HIST_FROM first
// season, HIST_UNITS seasons to play (default all), HIST_MATE=1 a league
// mate applies every season and is compared.

const env = (globalThis as any).process?.env ?? {};
const FILE = env.HIST_FILE as string | undefined;
const OUT = env.HIST_OUT as string;
const FROM = env.HIST_FROM ? Number(env.HIST_FROM) : undefined;
const UNITS = env.HIST_UNITS ? Number(env.HIST_UNITS) : Infinity;
const MATE_ON = !!env.HIST_MATE;
const LEADER = 9971;
const MATE = LEADER + 1;

const importNode = (name: string) => import(/* @vite-ignore */ name);

let fs: any;
const out = (name: string, data: unknown) =>
	fs.writeFileSync(`${OUT}/${name}`, JSON.stringify(data, null, 1));
const log = (...args: unknown[]) => {
	const line = args
		.map((a) => (typeof a === "string" ? a : JSON.stringify(a)))
		.join(" ");
	fs.appendFileSync(`${OUT}/log.txt`, line + "\n");
};

const storeNames = (db: any): string[] => [...db.objectStoreNames];

const dump = async (db: any) => {
	const res = new Map<string, Map<string, unknown>>();
	for (const store of storeNames(db)) {
		const tx = db.transaction(store);
		const rows = new Map<string, unknown>();
		let cursor = await tx.store.openCursor();
		while (cursor) {
			rows.set(JSON.stringify(cursor.key), cursor.value);
			cursor = await cursor.continue();
		}
		res.set(store, rows);
	}
	return res;
};
type Dump = Awaited<ReturnType<typeof dump>>;

const sizes = (d: Dump) => {
	const res: Record<string, { rows: number; mb: number }> = {};
	let total = 0;
	for (const [store, rows] of d) {
		let bytes = 0;
		for (const v of rows.values()) {
			bytes += JSON.stringify(v).length;
		}
		total += bytes;
		res[store] = { rows: rows.size, mb: Math.round(bytes / 1e4) / 100 };
	}
	res.TOTAL = { rows: 0, mb: Math.round(total / 1e4) / 100 };
	return res;
};

const copyInto = async (from: any, to: any) => {
	for (const store of storeNames(from)) {
		const rows = await from.getAll(store);
		const keys = await from.getAllKeys(store);
		const tx = to.transaction(store, "readwrite");
		await tx.store.clear();
		const inline = tx.store.keyPath !== null;
		for (let i = 0; i < rows.length; i++) {
			if (inline) {
				await tx.store.put(rows[i]);
			} else {
				await tx.store.put(rows[i], keys[i]);
			}
		}
		await tx.done;
	}
};

const payloadsOf = async (changes: SyncChange[]) => {
	const pieces = queuePieces(changes).map((piece) => piece.changes);
	const payloads: string[] = [];
	for (const piece of pieces) {
		let rest = piece;
		while (rest.length > 0) {
			const part = await firstPart(rest);
			payloads.push(part.serialized);
			rest = part.rest;
		}
	}
	return payloads;
};

const loadLeague = async (lid: number) => {
	idb.cache.stopAutoFlush();
	idb.league = await connectLeague(lid);
	g.setWithoutSavingToDB("lid", lid);
	idb.cache = new Cache();
	await idb.cache.fill();
	await league.loadGameAttributes();
};

const canonical = (value: unknown): string =>
	JSON.stringify(value, (_key, v) =>
		v && typeof v === "object" && !Array.isArray(v)
			? Object.fromEntries(
					Object.entries(v).sort(([a], [b]) => (a < b ? -1 : 1)),
				)
			: v,
	);

const compare = (a: Dump, b: Dump) => {
	const problems: string[] = [];
	for (const [store, rows] of a) {
		const other = b.get(store) ?? new Map();
		for (const [key, value] of rows) {
			if (
				store === "gameAttributes" &&
				DEVICE_LOCAL_GAME_ATTRIBUTES.has(JSON.parse(key))
			) {
				continue;
			}
			if (!other.has(key)) {
				problems.push(`${store} ${key}: missing on mate`);
			} else if (canonical(value) !== canonical(other.get(key))) {
				problems.push(`${store} ${key}: differs`);
			}
		}
		for (const key of other.keys()) {
			if (
				store === "gameAttributes" &&
				DEVICE_LOCAL_GAME_ATTRIBUTES.has(JSON.parse(key))
			) {
				continue;
			}
			if (!rows.has(key)) {
				problems.push(`${store} ${key}: only on mate`);
			}
		}
	}
	return problems;
};

// What a player's record lost or changed that isn't a season the history
// added before his own (ratings/lines/injuries/awards of seasons before his
// target, his school's paid rows, a pro's new school, College HOF).
const HISTORY_FIELDS = new Set([
	"ratings",
	"stats",
	"statsTids",
	"injuries",
	"awards",
	"school",
	"collegeHof",
]);
const playerProblems = (before: any, after: any, firstSeason: number) => {
	const problems: string[] = [];
	for (const f of new Set([...Object.keys(before), ...Object.keys(after)])) {
		if (canonical(before[f]) === canonical(after[f])) {
			continue;
		}
		if (!HISTORY_FIELDS.has(f)) {
			problems.push(`field ${f}`);
			continue;
		}
		if (
			f === "ratings" ||
			f === "stats" ||
			f === "injuries" ||
			f === "awards"
		) {
			// Everything from his own seasons kept, in order.
			const keep = (rows: any[]) =>
				rows.filter((r) =>
					f === "stats"
						? !isSchoolTid(r.tid) || r.season >= firstSeason
						: r.season >= firstSeason || (f === "ratings" && false),
				);
			const own = before[f] as any[];
			const now = after[f] as any[];
			const ownKept = own.filter(
				(r) => !now.some((x) => canonical(x) === canonical(r)),
			);
			if (ownKept.length > 0) {
				problems.push(`${f}: ${ownKept.length} own rows gone`);
			}
			void keep;
		}
		if (f === "statsTids") {
			const gone = (before.statsTids as number[]).filter(
				(t) => !after.statsTids.includes(t),
			);
			if (gone.length > 0) {
				problems.push("statsTids lost");
			}
		}
		if (f === "school" && before.school) {
			for (const k of Object.keys(before.school)) {
				if (
					k !== "paid" &&
					canonical(before.school[k]) !== canonical(after.school?.[k])
				) {
					problems.push(`school.${k}`);
				}
			}
		}
	}
	return problems;
};

test.skipIf(!FILE)(
	"College History on a league file",
	{ timeout: 12 * 3600_000 },
	async () => {
		fs = await importNode("node:fs");
		const zlib = await importNode("node:zlib");
		fs.mkdirSync(OUT, { recursive: true });
		fs.writeFileSync(`${OUT}/log.txt`, "");
		await importNode("fake-indexeddb/auto");
		Math.random = makeSeededRandom(Number(env.HIST_SEED ?? 1));
		(idb as any).league = undefined;
		const heap = () =>
			Math.round((globalThis as any).process.memoryUsage().heapUsed / 1e6);

		let t0 = performance.now();
		const data = JSON.parse(zlib.gunzipSync(fs.readFileSync(FILE)).toString());
		const ga: Record<string, unknown> = {};
		if (Array.isArray(data.gameAttributes)) {
			for (const { key, value } of data.gameAttributes) {
				ga[key] = value;
			}
		} else {
			Object.assign(ga, data.gameAttributes);
		}
		let maxGid = -1;
		for (const gm of data.games ?? []) {
			if (!isCollegeGid(gm.gid)) {
				maxGid = Math.max(maxGid, gm.gid);
			}
		}
		const proTeams = data.teams.filter((t: any) => !isSchoolTid(t.tid));
		idb.cache.stopAutoFlush();
		g.setWithoutSavingToDB("nextPhase", undefined as any);
		const userTid = (ga.userTid as any)?.at?.(-1)?.value ?? ga.userTid ?? 0;
		await league.createStream(data, {
			conditions,
			confs: ga.confs,
			divs: ga.divs,
			fromFile: {
				gameAttributes: ga,
				hasRookieContracts: true,
				maxGid,
				startingSeason: data.startingSeason,
				teams: proTeams,
				version: data.version,
			},
			getLeagueOptions: undefined,
			keptKeys: new Set(Object.keys(data)),
			lid: LEADER,
			name: "HIST",
			setLeagueCreationStatus: () => {},
			settings: Object.fromEntries(
				Object.entries(helpers.deepCopy(ga)).map(([k, v]) => {
					if (
						Array.isArray(v) &&
						v.length > 0 &&
						v.every(
							(x: any) =>
								x && typeof x === "object" && "start" in x && "value" in x,
						) &&
						k !== "userSidHistory"
					) {
						const season = ga.season as number;
						const row =
							(v as any[]).findLast(
								(x) => x.start === null || season >= x.start,
							) ?? v[0];
						return [k, row.value];
					}
					return [k, v];
				}),
			),
			shuffleRosters: false,
			startingSeasonFromInput: undefined,
			teamsFromInput: proTeams,
			tid: userTid,
		} as any);
		await league.loadGameAttributes();
		const inFile = new Set(data.players.map((p: any) => p.pid));
		for (const p of await idb.cache.players.getAll()) {
			if (!inFile.has(p.pid)) {
				await idb.cache.players.delete(p.pid);
			}
		}
		await idb.cache.flush();
		log(
			`imported ${((performance.now() - t0) / 1000).toFixed(1)} s, season ${g.get("season")} phase ${g.get("phase")}, heap ${heap()} MB`,
		);

		const before = await dump(idb.league);
		out("sizes-before.json", sizes(before));
		if (MATE_ON) {
			const mateDb = await connectLeague(MATE);
			await copyInto(idb.league, mateDb);
			mateDb.close();
		}

		changeTracker.enable();
		changeTracker.reset();
		let captured: SyncChange[] = [];
		setAfterActionHook(async () => {
			captured.push(...(await captureChangeset()).changes);
			return true;
		});
		const versions: { action: string; payloads: string[] }[] = [];
		const api = (await import("../../worker/api/index.ts")).default as any;
		log("state", await api.main.collegeHistoryState());

		let units = 0;
		const unitLog: unknown[] = [];
		while (units < UNITS) {
			const state = await api.main.collegeHistoryState();
			if (state?.next !== undefined && state.next > state.to) {
				break;
			}
			t0 = performance.now();
			let res: any;
			await changeTracker.runCaptured(async () => {
				res = await api.main.playCollegeHistorySeason({ from: FROM });
			});
			captured.push(...(await captureChangeset()).changes);
			await idb.cache.flush();
			const secs = (performance.now() - t0) / 1000;
			const payloads = await payloadsOf(captured);
			const bytes = payloads.reduce((s, p) => s + p.length, 0);
			const byStore: Record<string, number> = {};
			for (const c of captured) {
				byStore[(c as any).store] = (byStore[(c as any).store] ?? 0) + 1;
			}
			versions.push({ action: "main.playCollegeHistorySeason", payloads });
			const line = {
				season: res.next - 1,
				secs: Math.round(secs * 10) / 10,
				writes: captured.length,
				byStore,
				payloads: payloads.length,
				mb: Math.round(bytes / 1e4) / 100,
				heap: heap(),
				planKb:
					Math.round(
						JSON.stringify(g.get("collegeHistory") ?? {}).length / 100,
					) / 10,
				stateKeys: Object.keys(g.get("collegeHistory")?.state ?? {})
					.map(
						(k) =>
							`${k}:${Math.round(JSON.stringify((g.get("collegeHistory")!.state as any)[k] ?? null).length / 1000)}`,
					)
					.join(" "),
				parked: await (idb.league as any).countFromIndex("players", "tid", -10),
				badPrestige: Object.values(
					g.get("collegeHistory")?.schools ?? {},
				).filter((x: any) => !Number.isFinite(x.prestige)).length,
				prestigeSample: Object.values(g.get("collegeHistory")?.schools ?? {})
					.slice(0, 5)
					.map((x: any) => [x.prestige, x.prestigeHistory]),
				ownPrestigeBad: (await idb.cache.schools.getAll()).filter(
					(x: any) => !Number.isFinite(x.prestige),
				).length,
			};
			unitLog.push(line);
			log("unit", line);
			captured = [];
			units += 1;
		}
		out("units.json", unitLog);

		const after = await dump(idb.league);
		out("sizes-after.json", sizes(after));

		// What changed in the league's own records.
		const firstSeason = g.get("collegeDraftFrom") as number;
		const report: Record<string, unknown> = {};
		for (const [store, rows] of before) {
			const other = after.get(store)!;
			let changed = 0;
			let removed = 0;
			const examples: string[] = [];
			const problems: Record<string, number> = {};
			for (const [key, value] of rows) {
				if (!other.has(key)) {
					removed += 1;
					if (examples.length < 5) {
						examples.push(`removed ${key}`);
					}
					continue;
				}
				const v2 = other.get(key);
				if (canonical(value) === canonical(v2)) {
					continue;
				}
				changed += 1;
				if (store === "players") {
					for (const p of playerProblems(value, v2, firstSeason)) {
						problems[p] = (problems[p] ?? 0) + 1;
						if (examples.length < 30) {
							examples.push(
								`${key} ${(value as any).firstName} ${(value as any).lastName} tid ${(value as any).tid}->${(v2 as any).tid} school ${JSON.stringify((value as any).school ?? null).slice(0, 120)} draft ${(value as any).draft?.year} born ${(value as any).born?.year}: ${p}${p === "field lastName" ? ` -> ${(v2 as any).lastName}` : ""}`,
							);
						}
					}
				} else if (examples.length < 12) {
					const fields: string[] = [];
					if (value && typeof value === "object") {
						for (const f of new Set([
							...Object.keys(value as any),
							...Object.keys(v2 as any),
						])) {
							if (canonical((value as any)[f]) !== canonical((v2 as any)[f])) {
								fields.push(f);
							}
						}
					}
					examples.push(`${key}: ${fields.join(",")}`);
				}
			}
			let added = 0;
			for (const key of other.keys()) {
				if (!rows.has(key)) {
					added += 1;
				}
			}
			if (changed || removed || added) {
				report[store] = { changed, removed, added, problems, examples };
			}
		}
		out("changes.json", report);
		log("changes", report);

		// Some pros' college careers.
		const names = (
			env.HIST_NAMES ??
			"Zion Williamson,Frank Kaminsky,Malcolm Brogdon,Kevin Durant,Anthony Davis,Stephen Curry,Draymond Green"
		).split(",");
		const careers: unknown[] = [];
		for (const name of names) {
			for (const [, p] of after.get("players")! as Map<string, any>) {
				if (`${p.firstName} ${p.lastName}` !== name) {
					continue;
				}
				const pb: any = before.get("players")!.get(String(p.pid));
				careers.push({
					name,
					pid: p.pid,
					born: p.born.year,
					draft: p.draft.year,
					college: p.college,
					school: p.school,
					ratings: p.ratings
						.filter((r: any) => r.season <= p.draft.year)
						.map((r: any) => [r.season, r.ovr, r.pot]),
					draftRowSame:
						canonical(
							pb?.ratings?.find((r: any) => r.season === p.draft.year),
						) ===
						canonical(p.ratings.find((r: any) => r.season === p.draft.year)),
					lines: p.stats
						.filter((r: any) => isSchoolTid(r.tid))
						.map((r: any) => [
							r.season,
							r.tid,
							r.playoffs,
							r.gp,
							Math.round((10 * r.pts) / Math.max(1, r.gp)) / 10,
						]),
					awards: p.awards
						.filter((a: any) => a.season < firstSeason)
						.map((a: any) => `${a.season} ${a.type}`),
				});
			}
		}
		out("careers.json", careers);

		// College seasons kept.
		const seasonsKept: Record<string, unknown> = {};
		for (const [, ts] of after.get("teamSeasons")! as Map<string, any>) {
			if (isSchoolTid(ts.tid)) {
				const s = (seasonsKept[ts.season] ??= { schools: 0, games: 0 }) as any;
				s.schools += 1;
				s.games += ts.won + ts.lost;
			}
		}
		out("school-seasons.json", seasonsKept);
		const eventTypes: Record<string, { n: number; kb: number }> = {};
		for (const [key, ev] of after.get("events")! as Map<string, any>) {
			if (before.get("events")!.has(key)) {
				continue;
			}
			const t = (eventTypes[ev.type] ??= { n: 0, kb: 0 });
			t.n += 1;
			t.kb += JSON.stringify(ev).length / 1000;
		}
		for (const t of Object.values(eventTypes)) {
			t.kb = Math.round(t.kb);
		}
		out("event-types.json", eventTypes);
		// Players the history made, by where they ended up.
		const made: Record<string, number> = {};
		let madeBytes = 0;
		for (const [key, p] of after.get("players")! as Map<string, any>) {
			if (before.get("players")!.has(key)) {
				continue;
			}
			const k =
				p.tid === -10
					? `-10 ${p.school ? "y" + (p.ratings.at(-1).season - p.school.year0 + 1) + (p.school.exit ?? "") : "noschool"} ${p.recruit ? (p.recruit.transfer ? "portal" : "recruit" + p.recruit.season) : ""}`
					: `${p.tid} ${p.school?.exit ?? "-"}`;
			made[k] = (made[k] ?? 0) + 1;
			madeBytes += JSON.stringify(p).length;
		}
		{
			const parked: Record<string, number> = {};
			const samples: unknown[] = [];
			for (const [key, p] of after.get("players")! as Map<string, any>) {
				if (p.tid !== -10) {
					continue;
				}
				const k = `made${before.get("players")!.has(key) ? "0" : "1"} y0=${p.school?.year0} ${p.recruit ? (p.recruit.transfer ? `portal${p.recruit.committed !== undefined ? "+c" : ""}` : `rec${p.recruit.season}`) : "-"} r=${p.ratings.at(-1).season} s=${p.stats.at(-1)?.season ?? "-"}`;
				parked[k] = (parked[k] ?? 0) + 1;
				if (samples.length < 12 && Math.random() < 0.01) {
					samples.push({
						pid: p.pid,
						school: p.school,
						recruit: p.recruit && {
							...p.recruit,
							suitors: p.recruit.suitors?.length,
							coached: undefined,
						},
						ratings: p.ratings.map((r: any) => [r.season, r.ovr]),
						stats: p.stats.map((r: any) => [r.season, r.tid, r.gp, r.min]),
					});
				}
			}
			out("parked.json", {
				parked: Object.fromEntries(
					Object.entries(parked).sort((a, b) => b[1] - a[1]),
				),
				samples,
			});
		}
		out("made-players.json", {
			made,
			avgKb:
				Math.round(
					madeBytes /
						Math.max(
							1,
							Object.values(made).reduce((a, b) => a + b, 0),
						) /
						100,
				) / 10,
		});
		const collegeGames = [...after.get("games")!.keys()].filter((k) =>
			isCollegeGid(Number(k)),
		).length;
		log(
			"college games kept",
			collegeGames,
			"players",
			after.get("players")!.size,
			"tids",
			JSON.stringify(
				Object.entries(
					[...after.get("players")!.values()].reduce((m: any, p: any) => {
						const t = isSchoolTid(p.tid) ? "school" : String(p.tid);
						m[t] = (m[t] ?? 0) + 1;
						return m;
					}, {}),
				),
			),
		);

		if (MATE_ON) {
			changeTracker.disable();
			await loadLeague(MATE);
			let version =
				(
					await (idb.league as any).get(
						"gameAttributes",
						"syncV2AppliedVersion",
					)
				)?.value ?? 0;
			const tA = performance.now();
			for (const v of versions) {
				for (const payload of v.payloads) {
					version += 1;
					const changeset = deserializeChangeset(
						await decompressSerialized(payload),
					);
					const res = await applyVersionedChangeset({
						version,
						authorId: "leader",
						action: v.action,
						changeset,
						at: Date.now(),
					} as any);
					assert.strictEqual(res, "apply");
					if (
						changeset.changes.some((c: any) => c.store === "gameAttributes")
					) {
						await league.loadGameAttributes();
					}
				}
			}
			await idb.cache.flush();
			log(`mate applied: ${((performance.now() - tA) / 1000).toFixed(1)} s`);
			const mateAfter = await dump(idb.league);
			const problems = compare(after, mateAfter);
			log(
				`leader vs mate differences: ${problems.length}`,
				problems.slice(0, 30),
			);
			out("sync-problems.json", problems);
		}
	},
);
