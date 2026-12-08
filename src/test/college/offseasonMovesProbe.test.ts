import { beforeAll, test } from "vitest";
import { PHASE } from "../../common/constants.ts";
import { makeSeededRandom } from "../../common/random.ts";
import type { EventBBGM } from "../../common/types.ts";
import {
	draft,
	freeAgents,
	game,
	league,
	phase,
	season as seasonCore,
} from "../../worker/core/index.ts";
import { idb } from "../../worker/db/index.ts";
import { g, helpers } from "../../worker/util/index.ts";
import { formatEventText } from "../../worker/util/formatEventText.ts";
import { testDefaultSettings } from "../../worker/views/newLeague.ts";
import { isCollegeEvent, isSchoolTid } from "../../common/college.ts";
import { conditions, createLeague } from "./proCollegeRun.ts";
import { collegeLevelPlayers } from "../../worker/core/collegeLevel/players.ts";
import { isReturning } from "../../worker/core/collegeLevel/stay.ts";
import { collegeStayAction } from "../../worker/core/collegeLevel/stay.ts";
import { collegeBoardAction } from "../../worker/core/collegeLevel/actions.ts";

// THE COLLEGE OFFSEASON'S MOVES, LOGGED (Alex, 2026-12-08: "if they come
// back to their team that should be a transaction"). A league played from
// where it is to the next regular season; at the draft lottery, everyone
// returning (stay.ts isReturning) is noted, and at the end each one's moves
// in the news: re-signed, into the portal, released, to the draft. One JSON
// line of counts and sample texts to MOVES_OUT.
//
// MOVES_FILE: a league file as exported (.json or .json.gz); without one a
// new random players league with college. MOVES_COACH=1: someone coaches a
// school (God Mode) and pays all his returning players' asks at Stay or
// Leave. Skipped unless MOVES_OUT is set.

const env = (globalThis as any).process?.env ?? {};
const OUT = env.MOVES_OUT as string | undefined;
const FILE = env.MOVES_FILE as string | undefined;
const SEED = Number(env.MOVES_SEED ?? 1);

const importNode = (name: string) => import(/* @vite-ignore */ name);

beforeAll(async () => {
	await importNode("fake-indexeddb/auto");
	Math.random = makeSeededRandom(SEED);
	(idb as any).league = undefined;
});

// A league file as the New League page imports it (talentProbe.test.ts).
const createFromFile = async (lid: number, file: string) => {
	idb.cache.stopAutoFlush();
	const fs = await importNode("node:fs");
	const zlib = await importNode("node:zlib");
	let buf = fs.readFileSync(file);
	if (file.endsWith(".gz")) {
		buf = zlib.gunzipSync(buf);
	}
	const data = JSON.parse(buf.toString("utf8"));
	const ga: Record<string, any> = Array.isArray(data.gameAttributes)
		? Object.fromEntries(
				data.gameAttributes.map((row: any) => [row.key, row.value]),
			)
		: data.gameAttributes;
	const current = (value: any) =>
		Array.isArray(value) &&
		value.length > 0 &&
		value[0] &&
		typeof value[0] === "object" &&
		"start" in value[0]
			? value.at(-1).value
			: value;
	const settings: Record<string, unknown> = helpers.deepCopy(
		testDefaultSettings(),
	);
	for (const key of Object.keys(settings)) {
		if (ga[key] !== undefined) {
			settings[key] = current(ga[key]);
		}
	}
	const proTeams = data.teams.filter((t: any) => !isSchoolTid(t.tid));
	await league.createStream(data, {
		conditions,
		confs: current(ga.confs),
		divs: current(ga.divs),
		fromFile: {
			gameAttributes: ga,
			hasRookieContracts: true,
			maxGid: undefined,
			startingSeason: data.startingSeason ?? ga.startingSeason,
			teams: proTeams,
			version: data.version,
		},
		getLeagueOptions: undefined,
		keptKeys: new Set(Object.keys(data)),
		lid,
		name: "Moves probe (file)",
		setLeagueCreationStatus: () => {},
		settings,
		shuffleRosters: false,
		startingSeasonFromInput: undefined,
		teamsFromInput: proTeams,
		tid: 0,
	} as any);
	await league.loadGameAttributes();
};

const plain = (html: string) => html.replace(/<[^>]+>/g, "");

test.skipIf(!OUT)(
	"college offseason moves are logged",
	{ timeout: 12 * 3600 * 1000 },
	async () => {
		const fs = await importNode("node:fs");
		const t0 = performance.now();
		if (FILE) {
			await createFromFile(9100 + SEED, FILE);
		} else {
			await createLeague(9200 + SEED, true);
		}
		await league.setGameAttributes({
			spectator: true,
			realisticFaces: false,
		} as any);
		const start = g.get("season");
		const target = start + 1;
		let coachedSid: number | undefined;
		if (env.MOVES_COACH) {
			await league.setGameAttributes({ godMode: true, spectator: false });
			const schools = await idb.cache.schools.getAll();
			coachedSid = schools.sort((a, b) => b.prestige - a.prestige)[5]!.sid;
			const res = await collegeBoardAction({ type: "coach", sid: coachedSid });
			if ((res as any)?.error) {
				throw new Error((res as any).error);
			}
		}
		const eidStart =
			(await idb.cache.events.getAll()).reduce(
				(max, e) => Math.max(max, e.eid),
				-1,
			) + 1;
		let returning = new Map<number, number>();
		let payResult: unknown;
		let guard = 0;
		while (
			!(g.get("season") === target && g.get("phase") === PHASE.REGULAR_SEASON)
		) {
			guard += 1;
			if (guard > 80) {
				throw new Error(`stuck ${g.get("season")} ${g.get("phase")}`);
			}
			for (const event of await idb.cache.scheduledEvents.getAll()) {
				if (event.type === "expansionDraft") {
					await idb.cache.scheduledEvents.delete(event.id);
				}
			}
			const ph = g.get("phase");
			if (ph === PHASE.PRESEASON) {
				await phase.newPhase(PHASE.REGULAR_SEASON, conditions);
			} else if (
				ph === PHASE.REGULAR_SEASON ||
				ph === PHASE.AFTER_TRADE_DEADLINE
			) {
				await game.play(
					(await seasonCore.getDaysLeftSchedule()) + 10,
					conditions,
				);
			} else if (ph === PHASE.PLAYOFFS) {
				await game.play(100, conditions);
			} else if (ph === PHASE.DRAFT_LOTTERY) {
				const season = g.get("season");
				returning = new Map(
					(await collegeLevelPlayers())
						.filter((p) => isReturning(p, season))
						.map((p) => [p.pid, p.school!.sid]),
				);
				if (coachedSid !== undefined) {
					payResult = await collegeStayAction({ type: "payAll" });
				}
				await phase.newPhase(PHASE.DRAFT, conditions);
			} else if (ph === PHASE.DRAFT) {
				await draft.runPicks({ type: "untilEnd" }, conditions);
				await phase.newPhase(PHASE.AFTER_DRAFT, conditions);
			} else if (ph === PHASE.AFTER_DRAFT) {
				await phase.newPhase(PHASE.RESIGN_PLAYERS, conditions);
			} else if (ph === PHASE.RESIGN_PLAYERS) {
				await phase.newPhase(PHASE.FREE_AGENCY, conditions);
			} else if (ph === PHASE.FREE_AGENCY) {
				await freeAgents.play(g.get("daysLeft"), conditions);
			} else {
				throw new Error(`phase ${ph}`);
			}
		}

		const events = (await idb.cache.events.getAll()).filter(
			(e) => e.eid >= eidStart && isCollegeEvent(e),
		);
		const kindOf = (e: EventBBGM, text: string) => {
			if (e.type === "draft") {
				return /declared/.test(text)
					? "draft:declared"
					: /withdrew/.test(text)
						? "draft:withdrew"
						: "draft:lost";
			}
			if (e.type === "freeAgent") {
				return e.tids.length > 1
					? "signed:transfer"
					: e.college?.walkOn
						? "signed:walkOn"
						: "signed:recruit";
			}
			if (e.type === "collegePortal") {
				return /found no school/.test(text)
					? "portal:unsigned"
					: "portal:entered";
			}
			return e.type;
		};
		const counts: Record<string, number> = {};
		const samples: Record<string, string[]> = {};
		const byPid = new Map<number, string[]>();
		let bytes = 0;
		let missingText = 0;
		for (const e of events) {
			const text = plain(await formatEventText(e));
			if (!text) {
				missingText += 1;
			}
			bytes += JSON.stringify(e).length;
			const kind = kindOf(e, text);
			counts[kind] = (counts[kind] ?? 0) + 1;
			const list = (samples[kind] ??= []);
			if (list.length < 3) {
				list.push(text);
			}
			for (const pid of e.pids ?? []) {
				byPid.set(pid, [...(byPid.get(pid) ?? []), kind]);
			}
		}
		// Every returning player: what became of him, in the news.
		const outcomes: Record<string, number> = {};
		const silent: number[] = [];
		let doubleReSigned = 0;
		for (const pid of returning.keys()) {
			const kinds = byPid.get(pid) ?? [];
			const outcome = kinds.includes("reSigned")
				? kinds.includes("release")
					? "reSigned+released"
					: kinds.includes("portal:entered")
						? "reSigned+portal(BAD)"
						: "reSigned"
				: kinds.includes("portal:entered")
					? "portal"
					: kinds.includes("draft:lost")
						? "draft"
						: kinds.includes("release")
							? "released"
							: "none";
			if (kinds.filter((k) => k === "reSigned").length > 1) {
				doubleReSigned += 1;
			}
			outcomes[outcome] = (outcomes[outcome] ?? 0) + 1;
			if (outcome === "none" && silent.length < 10) {
				silent.push(pid);
			}
		}
		const silentWho = [];
		for (const pid of silent) {
			const p = await idb.cache.players.get(pid);
			silentWho.push({
				pid,
				tid: p?.tid,
				school: p?.school,
				recruit: !!p?.recruit,
			});
		}
		let coached;
		if (coachedSid !== undefined) {
			const tid = 100000 + coachedSid;
			const mine = events.filter((e) => e.tids?.includes(tid));
			const texts = [];
			for (const e of mine.slice(0, 40)) {
				texts.push(`${e.type}: ${plain(await formatEventText(e))}`);
			}
			coached = { sid: coachedSid, payResult, texts };
		}
		fs.appendFileSync(
			OUT,
			`${JSON.stringify({
				file: FILE ?? "new",
				start,
				secs: Math.round((performance.now() - t0) / 1000),
				events: events.length,
				kb: Math.round(bytes / 1024),
				missingText,
				counts,
				returning: returning.size,
				outcomes,
				doubleReSigned,
				silentWho,
				samples,
				coached,
			})}\n`,
		);
	},
);
