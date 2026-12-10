import { assert, test } from "vitest";
import {
	simulatePlayoffBracket,
	type BracketMatchup,
	type PlayInState,
} from "../../../common/sportsbookFutures.ts";
import {
	BOOK_DOUBT_DOF,
	BOOK_DOUBT_SIGMAS,
	type HurtRisk,
} from "../../../common/futuresDoubt.ts";
import { priceBoard } from "./futuresPricing.ts";
import { injuryLengths } from "../smartCpu/playThroughOdds.ts";
import { defaultInjuries } from "../../util/defaultInjuries.ts";

// THE BOOK'S DOUBT AGAINST REAL TITLE BOARDS (futuresDoubt.ts). Three real
// boards at the start of the playoffs, each team with its real point
// differential (basketball-reference SRS) and the price posted, priced here
// the way the game prices its own bracket: the doubt, every rotation player's
// injuries at the engine's rate, the exact bracket and the book's hold.
//
// The quick test checks the fitted doubt still lands the anchors a real book
// posted. The fit itself (a grid of scales and tails, several seeds) runs
// only on demand:
//
//   SB_FIT=1 SB_SCALES=1,1.5,2,2.5,3 SB_DOFS=3,4,6,1000 SB_SEEDS=7,8 \
//     npx vitest run --project basketball \
//       src/worker/core/sportsbook/futuresBookDoubt.test.ts
//
// Fitted 2026-12-10: t with 6 degrees of freedom at 2 points (log-odds error
// 0.35, the same as a normal at 2.5 and a t of 4 at 1.5; a t of 3 at 2 or
// more prices the longshots too short, nothing at all leaves them at the top
// rung where the books posted +25000 to +100000).

const env: Record<string, string | undefined> =
	(globalThis as any).process?.env ?? {};

// [team, SRS, posted price] in seed order, 1-8 (1-10 with a play-in: 7-10
// play in). NaN: the price wasn't found.
type Conf = [string, number, number][];
const BOARDS: { name: string; east: Conf; west: Conf; playIn: boolean }[] = [
	{
		// Westgate SuperBook 4/14/2016 (ESPN), the rest from a pre-playoff
		// list (Bleacher Report).
		name: "2016",
		playIn: false,
		east: [
			["CLE", 5.45, 300],
			["TOR", 4.08, 2500],
			["MIA", 1.51, Number.NaN],
			["ATL", 3.49, 7500],
			["BOS", 2.84, 6600],
			["CHA", 2.36, 15000],
			["IND", 1.62, Number.NaN],
			["DET", 0.43, 20000],
		],
		west: [
			["GSW", 10.38, -140],
			["SAS", 10.28, 350],
			["OKC", 7.09, 1600],
			["LAC", 4.13, Number.NaN],
			["POR", 0.98, Number.NaN],
			["DAL", -0.02, 25000],
			["MEM", -2.13, 100000],
			["HOU", 0.34, 50000],
		],
	},
	{
		// DraftKings 4/14/2025 (Sports Illustrated).
		name: "2025",
		playIn: true,
		east: [
			["CLE", 8.81, 700],
			["BOS", 8.28, 190],
			["NYK", 3.59, 2500],
			["IND", 1.68, 8000],
			["MIL", 2.12, 11000],
			["DET", 1.73, 50000],
			["ORL", -0.7, 100000],
			["ATL", -1.41, 200000],
			["CHI", -1.83, 200000],
			["MIA", 0.11, 200000],
		],
		west: [
			["OKC", 12.7, 165],
			["HOU", 4.97, 8000],
			["LAL", 1.45, 1400],
			["DEN", 3.97, 2500],
			["LAC", 4.84, 4000],
			["MIN", 5.15, 6500],
			["GSW", 3.56, 1700],
			["MEM", 4.79, 30000],
			["SAC", 0.58, 200000],
			["DAL", -0.74, 200000],
		],
	},
	{
		// DraftKings 4/13/2026 (Sports Illustrated).
		name: "2026",
		playIn: true,
		east: [
			["DET", 7.53, 2200],
			["BOS", 7.37, 550],
			["NYK", 6.05, 1800],
			["CLE", 3.78, 1600],
			["TOR", 2.75, 25000],
			["ATL", 2.38, 13000],
			["PHI", -0.27, 17000],
			["ORL", 0.81, 35000],
			["CHA", 4.48, 17000],
			["MIA", 2.35, 70000],
		],
		west: [
			["OKC", 11.04, 110],
			["SAS", 8.28, 500],
			["DEN", 4.97, 950],
			["LAL", 1.68, 25000],
			["HOU", 4.87, 6000],
			["MIN", 3.07, 9000],
			["PHO", 1.75, 60000],
			["POR", -0.29, 200000],
			["LAC", 0.96, 70000],
			["GSW", -0.34, 80000],
		],
	},
];

// Real basketball: a game's margin varies about 13 points, a playoff home
// floor is worth about 2.5.
const REAL_SIGMA = 13;
const REAL_PLAYOFF_HCA = 2.5;

// A real team's rotation, for its injuries: minutes by place, and what each
// man is worth to it (points), roughly as a good NBA team's are. Playing hurt
// he keeps this share of his worth with 1-4 days left (as the engine plays a
// team's best player: smartCpu/playThrough.ts), out past that.
const MINUTES = [36, 34, 32, 30, 28, 22, 19, 16];
const WORTH = [5, 3, 2, 1.5, 1, 0.8, 0.6, 0.4];
const KEPT = [0.88, 0.7, 0.55, 0.4];
const lengths = injuryLengths(defaultInjuries);
const realRisks: HurtRisk[] = MINUTES.map((minutes, k) => ({
	hazard: 0.00064 * minutes,
	lengths,
	drop: [0, ...KEPT.map((kept) => -(1 - kept) * WORTH[k]!), -WORTH[k]!],
}));

// Seeds 1v8, 4v5, 3v6, 2v7, as BBGM's bracket orders them.
const ORDER: [number, number][] = [
	[0, 7],
	[3, 4],
	[2, 5],
	[1, 6],
];

const priceRealBoard = (
	board: (typeof BOARDS)[number],
	doubt: { scale: number; dof: number } | undefined,
	seed: number,
	iterations: number,
) => {
	const teams: { tid: number; abbrev: string; srs: number; price: number }[] =
		[];
	const matchups: BracketMatchup[] = [];
	const playIns: PlayInState[] = [];
	for (const [cid, conf] of [board.east, board.west].entries()) {
		const tids = conf.map(([abbrev, srs, price]) => {
			const tid = teams.length;
			teams.push({ tid, abbrev, srs, price });
			return tid;
		});
		for (const [a, b] of ORDER) {
			matchups.push({
				home: { tid: tids[a]!, cid, won: 0 },
				away: {
					tid: tids[b]!,
					cid,
					won: 0,
					...(board.playIn && b >= 6 ? { pending: true } : {}),
				},
			});
		}
		if (board.playIn) {
			playIns.push([
				{ home: { tid: tids[6]!, cid }, away: { tid: tids[7]!, cid } },
				{ home: { tid: tids[8]!, cid }, away: { tid: tids[9]!, cid } },
			]);
		}
	}
	const result = simulatePlayoffBracket({
		matchups,
		startRound: 0,
		numGamesPlayoffSeries: [7, 7, 7, 7],
		ratings: new Map(teams.map((t) => [t.tid, t.srs])),
		iterations,
		seed,
		ratingUncertainty: 0,
		hcaPoints: REAL_PLAYOFF_HCA,
		sigma: REAL_SIGMA,
		playIns,
		seedOrder: new Map(
			[...teams].sort((a, b) => b.srs - a.srs).map((t, i) => [t.tid, i]),
		),
		...(doubt ? { bookDoubt: doubt } : {}),
		hurtRisks: new Map(teams.map((t) => [t.tid, realRisks])),
	});
	const prices = priceBoard(result.titleProb, 0);
	return teams.map((t) => ({ ...t, model: prices.get(t.tid)! }));
};

const logOdds = (american: number) =>
	Math.log10(american > 0 ? american / 100 + 1 : 100 / -american + 1);

const fitted = {
	scale: BOOK_DOUBT_SIGMAS * REAL_SIGMA,
	dof: BOOK_DOUBT_DOF,
};

test("the fitted doubt prices real boards' anchors as real books did", () => {
	const board2016 = priceRealBoard(BOARDS[0]!, fitted, 1, 512);
	const price = (abbrev: string) =>
		board2016.find((t) => t.abbrev === abbrev)!.model;
	// The 55-27 Thunder, a 3-seed behind the 73-win Warriors and 67-win
	// Spurs: +1600 at Westgate.
	assert.isAtLeast(price("OKC"), 600);
	assert.isAtMost(price("OKC"), 3000);
	// The 6-seed Mavericks and 8-seed Rockets, ten points behind both:
	// +25000 and +50000, priced - not at the top rung.
	assert.isAtLeast(price("DAL"), 10_000);
	assert.isBelow(price("DAL"), 200_000);
	assert.isAtLeast(price("HOU"), 10_000);
	assert.isBelow(price("HOU"), 200_000);
	// Without the doubt those two can't be priced at all.
	const noDoubt = priceRealBoard(BOARDS[0]!, undefined, 1, 256);
	assert.strictEqual(noDoubt.find((t) => t.abbrev === "DAL")!.model, 200_000);
});

test.skipIf(!env.SB_FIT)(
	"fit the book's doubt to real boards",
	{ timeout: 3_600_000 },
	() => {
		const scales = (env.SB_SCALES ?? "1,1.5,2,2.5,3").split(",").map(Number);
		const dofs = (env.SB_DOFS ?? "3,4,6,1000").split(",").map(Number);
		const seeds = (env.SB_SEEDS ?? "7").split(",").map(Number);
		const iterations = Number(env.SB_ITERS ?? 256);
		for (const dof of dofs) {
			for (const scale of scales) {
				let sse = 0;
				let n = 0;
				const rows: string[] = [];
				for (const board of BOARDS) {
					const runs = seeds.map((seed) =>
						priceRealBoard(board, { scale, dof }, seed, iterations),
					);
					for (const [i, t] of runs[0]!.entries()) {
						if (Number.isNaN(t.price)) {
							continue;
						}
						for (const run of runs) {
							const model = run[i]!.model;
							// A team posted at the top rung only says "+100000 or
							// longer".
							const e =
								t.price >= 200_000
									? Math.min(0, logOdds(model) - logOdds(100_000))
									: logOdds(model) - logOdds(t.price);
							sse += e * e;
							n += 1;
						}
						rows.push(
							`${board.name} ${t.abbrev} ${t.price}/${runs.map((run) => run[i]!.model).join("/")}`,
						);
					}
				}
				(globalThis as any).process.stderr.write(
					`dof ${dof} scale ${scale} log-odds error ${Math.sqrt(sse / n).toFixed(3)}${env.SB_ROWS ? `\n  ${rows.join("\n  ")}` : ""}\n`,
				);
			}
		}
	},
);
