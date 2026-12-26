import { afterAll, assert, beforeAll, test } from "vitest";
import { makeSeededRandom } from "../common/random.ts";
import { PHASE, PLAYER } from "../common/constants.ts";
import type { Player } from "../common/types.ts";
import { appearanceForSeason } from "../common/playerAppearance.ts";
import { idb } from "../worker/db/index.ts";
import { g, helpers } from "../worker/util/index.ts";
import { league, realRosters } from "../worker/core/index.ts";
import { testDefaultSettings } from "../worker/views/newLeague.ts";
import { enableCollegeLevel } from "../worker/core/collegeLevel/index.ts";
import {
	applyFaceAgingToLeague,
	playerInScope,
} from "../worker/core/player/applyFaceAgingToLeague.ts";
import {
	facialHairLevel,
	facialHairLevelAt,
	familySeed,
	inferRaceFromFace,
	placesOf,
} from "../worker/util/realisticFaces.ts";
import { createLeague, runSeasons } from "./college/proCollegeRun.ts";

// Face Aging on "Fictional only" in a whole league, played FACE_PROBE_SEASONS
// seasons: a real players league with FACE_PROBE_REAL=1 (else random players),
// its college level on with FACE_PROBE_COLLEGE=1. After every preseason and
// every draft: no real player's face has moved since the league began (the
// faces Player Photos lists included), no retired player's or draft
// prospect's either, every made-up player's has aged a year and
// hand edits last. Then Face aging in the Danger Zone, twice.
// Writes what it counted to FACE_PROBE_OUT; skipped unless it is set.

const env = (globalThis as any).process?.env ?? {};
const OUT = env.FACE_PROBE_OUT as string | undefined;
const SEASONS = Number(env.FACE_PROBE_SEASONS ?? 3);
const REAL = env.FACE_PROBE_REAL === "1";
const COLLEGE = env.FACE_PROBE_COLLEGE === "1";

const LISTED_FACE = {
	fatness: 0.35,
	teamColors: ["#89bfd3", "#7a1319", "#07364f"],
	hairBg: { id: "none" },
	body: { id: "body", color: "#bb6d58", size: 0.95 },
	jersey: { id: "jersey" },
	ear: { id: "ear1", size: 1 },
	head: { id: "head1", shave: "rgba(0,0,0,0.05)" },
	eyeLine: { id: "none" },
	smileLine: { id: "none", size: 1 },
	miscLine: { id: "none" },
	facialHair: { id: "none" },
	eye: { id: "eye1", angle: 2 },
	eyebrow: { id: "eyebrow1", angle: 0 },
	hair: { id: "afro", color: "#272421", flip: false },
	mouth: { id: "straight", flip: false },
	nose: { id: "nose1", flip: false, size: 0.9 },
	glasses: { id: "none" },
	accessories: { id: "none" },
};

const hasListedFace = (srID: string | undefined) =>
	srID !== undefined && /[aeiou]\d\d$/.test(srID);

const importNode = (name: string) => import(/* @vite-ignore */ name);
const realRandom = Math.random;

beforeAll(async () => {
	await importNode("fake-indexeddb/auto");
	Math.random = makeSeededRandom(3);
	(idb as any).league = undefined;
});
afterAll(() => {
	Math.random = realRandom;
});

const FACES = {
	realisticFaces: true,
	faceAging: true,
	faceAgingPlayers: "fictional",
};

const createRealLeague = async () => {
	idb.cache.stopAutoFlush();
	const options = {
		type: "real" as const,
		season: 2025,
		phase: PHASE.PRESEASON,
		randomDebuts: false,
		randomDebutsKeepCurrent: false,
		realDraftRatings: "rookie" as const,
		realStats: "none" as const,
		includePlayers: true,
	};
	const file: any = await realRosters.getLeague(options);
	// Player Photos (Global Settings) lists a face for one in five of them.
	const faces: Record<string, unknown> = {};
	for (const { srID } of file.players) {
		if (hasListedFace(srID)) {
			faces[srID] = LISTED_FACE;
		}
	}
	await idb.meta.put("attributes", faces as any, "realPlayerPhotos");
	await league.createStream(file, {
		confs: file.gameAttributes?.confs ?? g.get("confs"),
		divs: file.gameAttributes?.divs ?? g.get("divs"),
		fromFile: {
			gameAttributes: file.gameAttributes,
			hasRookieContracts: true,
			maxGid: undefined,
			startingSeason: file.startingSeason,
			teams: file.teams,
			version: file.version,
		},
		getLeagueOptions: options,
		keptKeys: new Set([...Object.keys(file), "startingSeason", "version"]),
		lid: 8801,
		name: "Face aging probe",
		setLeagueCreationStatus: () => {},
		settings: { ...helpers.deepCopy(testDefaultSettings()), ...FACES },
		shuffleRosters: false,
		startingSeasonFromInput: undefined,
		teamsFromInput: helpers.addPopRank(helpers.deepCopy(file.teams)),
		tid: 0,
	} as any);
	await league.loadGameAttributes();
	await league.setGameAttributes({ spectator: true, ...FACES } as any);
	if (COLLEGE) {
		await league.setGameAttributes({ collegeLevel: true } as any);
		await enableCollegeLevel();
	}
};

const everyone = async (): Promise<Player[]> => {
	await idb.cache.flush();
	return (idb as any).getCopies.players({}, "noCopyCache");
};
const look = (p: Player) => JSON.stringify([p.face, p.imgURL]);

test.skipIf(!OUT)(
	"fictional only: only made-up players' faces age",
	{ timeout: 3600 * 1000 },
	async () => {
		const out: Record<string, unknown>[] = [];
		if (REAL) {
			await createRealLeague();
		} else {
			await createLeague(8800, COLLEGE, FACES);
		}

		// Faces given by hand to made-up players: dyed hair, a face of his own,
		// a photo.
		const hand = new Map<number, string>();
		{
			const madeUp = (await idb.cache.players.getAllWithSchools()).filter((p) =>
				playerInScope(p, "fictional"),
			);
			for (const p of madeUp.slice(0, 60)) {
				p.face.hair.color = "#3f2d22";
				p.face.eye.id = "eye7";
				if (p.pid % 3 === 0) {
					p.imgURL = "https://example.com/face.png";
				}
				await idb.cache.players.put(p);
				hand.set(p.pid, p.imgURL ?? "");
			}
		}

		const real = new Map<number, string>();
		const retired = new Map<number, string>();
		const prospects = new Map<number, string>();
		const last = new Map<number, string>();
		let listed = 0;

		const check = async (when: string, preseason: boolean) => {
			const season = g.get("season");
			const count: Record<string, number> = {};
			const add = (key: string, n = 1) => {
				count[key] = (count[key] ?? 0) + n;
			};
			for (const p of await everyone()) {
				if (!p.face) {
					continue;
				}
				const who = `${when} ${season}: pid ${p.pid} ${p.firstName} ${p.lastName}`;
				const now = look(p);
				if (playerInScope(p, "real")) {
					add("real");
					const first = real.get(p.pid);
					if (first === undefined) {
						real.set(p.pid, now);
						if (REAL && hasListedFace(p.srID)) {
							listed += 1;
							const { teamColors: _, ...rest } = p.face as any;
							const { teamColors: __, ...given } = LISTED_FACE as any;
							assert.deepStrictEqual(rest, { ...rest, ...given }, who);
						}
					} else {
						assert.strictEqual(now, first, `${who} (real) changed`);
					}
					assert.isUndefined(p.appearances, who);
					continue;
				}

				if (p.tid === PLAYER.RETIRED) {
					add("retired");
					const before = retired.get(p.pid);
					if (before !== undefined) {
						assert.strictEqual(now, before, `${who} (retired) changed`);
					}
					retired.set(p.pid, now);
					continue;
				}
				if (p.tid === PLAYER.UNDRAFTED) {
					add("prospects");
					const before = prospects.get(p.pid);
					if (before !== undefined) {
						assert.strictEqual(now, before, `${who} (prospect) changed`);
					}
					prospects.set(p.pid, now);
					continue;
				}

				const kind = p.school ? "college" : "pros";
				add(kind);
				const before = last.get(p.pid);
				if (preseason && before !== undefined) {
					// (Nothing has to move on a boy's face, only from 20 on.)
					if (season - p.born.year >= 20) {
						assert.notStrictEqual(now, before, `${who} did not age`);
					}
					// Last season still shows last season's face.
					const shown = appearanceForSeason(p, season - 1, season);
					assert.strictEqual(
						JSON.stringify([shown.face, shown.imgURL ?? p.imgURL]),
						before,
						`${who} last season's face`,
					);
					const then = JSON.parse(before)[0];
					for (const part of ["facialHair", "hair", "mouth", "accessories"]) {
						if (then[part].id !== (p.face as any)[part].id) {
							add(`${part} changed`);
						}
					}
				} else if (before !== undefined) {
					assert.strictEqual(now, before, `${who} changed mid-season`);
				}
				last.set(p.pid, now);

				if (hand.has(p.pid)) {
					add("by hand");
					assert.strictEqual(p.face.hair.color, "#3f2d22", who);
					assert.strictEqual(p.face.eye.id, "eye7", who);
					assert.strictEqual(p.imgURL ?? "", hand.get(p.pid)!, who);
				}

				// What he wears is what his own schedule says for his age.
				const places = placesOf(p.pid, familySeed(p.pid, p.relatives), () => 0);
				const level = facialHairLevelAt(
					season - p.born.year,
					places.facialHair,
					inferRaceFromFace(p.face),
				);
				add(
					level === facialHairLevel(p.face.facialHair.id)
						? "on schedule"
						: "off schedule",
				);
			}
			out.push({ when, season, ...count });
		};

		await check("created", false);
		await runSeasons({
			seasons: SEASONS,
			college: COLLEGE,
			heapMB: () => 0,
			sizes: async () => ({}),
			write: () => {},
			atPreseason: async (season: number) => {
				if (season > g.get("startingSeason")) {
					await check("preseason", true);
				}
			},
			afterPhase: async (ph: number) => {
				if (ph === PHASE.PLAYOFFS || ph === PHASE.AFTER_DRAFT) {
					await check(`after ${ph}`, false);
				}
			},
		} as any);
		await check("end", true);

		// The Danger Zone's Face aging on the same scope, twice: the men who
		// have been aging all along stay who they are, and no real player's
		// face is touched.
		const before = new Map((await everyone()).map((p) => [p.pid, look(p)]));
		let moved = 0;
		let replayed = 0;
		for (const run of [1, 2]) {
			await applyFaceAgingToLeague("fictional");
			for (const p of await everyone()) {
				if (playerInScope(p, "real") || p.tid === PLAYER.RETIRED) {
					assert.strictEqual(look(p), before.get(p.pid), `run ${run}`);
				} else if (p.face) {
					replayed += 1;
					if (look(p) !== before.get(p.pid)) {
						moved += 1;
						if (moved <= 3) {
							out.push({
								was: JSON.parse(before.get(p.pid)!)[0],
								is: p.face,
								tid: p.tid,
								pid: p.pid,
								draft: p.draft.year,
								born: p.born.year,
								hand: hand.has(p.pid),
							});
						}
					}
					before.set(p.pid, look(p));
				}
			}
			out.push({ dangerZone: run, replayed, moved });
			moved = 0;
			replayed = 0;
		}
		out.push({ listed, real: real.size });
		const fs = await importNode("node:fs");
		fs.writeFileSync(OUT, out.map((x) => JSON.stringify(x)).join("\n"));
	},
);
