import { assert, describe, test } from "vitest";
import {
	dayText,
	FOOTBALL_SCORE_BUG_PRESETS,
	bugDrawn,
	localBroadcasts,
	mapScoreBugURLs,
	NOT_TEAM_LOOKS,
	parseScoreBug,
	recordText,
	SCORE_BUG_PRESETS,
	scoreBugForGame,
	leadText,
	scoreBugPictureIds,
} from "./scoreBug.ts";
import type { ScoreBugStyle } from "./types.ts";

const ok: ScoreBugStyle = {
	width: 400,
	height: 50,
	pieces: [{ show: "clock", x: 0, y: 0, w: 60, h: 50 }],
};

describe("parseScoreBug", () => {
	test("a team looks file: says where it goes", () => {
		assert.strictEqual(
			parseScoreBug({ teamLooks: 1, teams: [] }),
			NOT_TEAM_LOOKS,
		);
	});

	test("takes every preset as it is", () => {
		for (const { name, style } of SCORE_BUG_PRESETS) {
			assert.deepStrictEqual(parseScoreBug(style), style, name);
		}
	});

	test("football's: the down and distance for the shot clock, no fouls, all inside", () => {
		assert.strictEqual(
			FOOTBALL_SCORE_BUG_PRESETS.length,
			SCORE_BUG_PRESETS.length,
		);
		for (const { name, style } of FOOTBALL_SCORE_BUG_PRESETS) {
			assert.deepStrictEqual(parseScoreBug(style), style, name);
			const shows = style.pieces.map((p) => p.show);
			assert.include(shows, "down", name);
			for (const gone of ["shotClock", "awayFouls", "homeFouls"] as const) {
				assert.notInclude(shows, gone, name);
			}
			for (const p of style.pieces) {
				assert.isAtMost(p.x + p.w, style.width, `${name} ${p.show}`);
				assert.isAtMost(p.y + p.h, style.height, `${name} ${p.show}`);
			}
		}
	});

	test("takes a small bug with its options", () => {
		const bug = {
			...ok,
			span: 0.5,
			place: "left",
			image: "pic:3",
			pieces: [
				{
					show: "text",
					x: 0,
					y: 0,
					w: 10,
					h: 10,
					text: "LIVE",
					align: "center",
					italic: true,
					color: "home0",
				},
				// (A name in room for 9 letters; the quarter in words.)
				{ show: "homeName", x: 10, y: 0, w: 40, h: 10, letters: 9 },
				{ show: "period", x: 50, y: 0, w: 40, h: 10, text: "{n}{th} QUARTER" },
			],
		};
		assert.deepStrictEqual(parseScoreBug(bug), bug as unknown);
	});

	test("takes a broadcast's look: fonts, team colors in CSS, shapes", () => {
		const bug = {
			...ok,
			shadow: "none",
			font: "Broadcast Sans",
			fonts: [{ name: "Broadcast Sans", src: "pic:7" }],
			pieces: [
				{
					show: "homeScore",
					x: 0,
					y: 0,
					w: 60,
					h: 50,
					background: "linear-gradient(90deg, home0, home1)",
					border: "2px solid home2",
					clip: "polygon(8% 0, 100% 0, 92% 100%, 0 100%)",
					shadow: "0 0.05em 0.1em rgba(0,0,0,.6)",
					blend: "multiply",
					spacing: 1.5,
					upper: true,
				},
				{
					show: "image",
					x: 0,
					y: 0,
					w: 10,
					h: 10,
					image: "pic:8",
					fit: "fill",
				},
			],
		};
		assert.deepStrictEqual(parseScoreBug(bug), bug as unknown);
	});

	test("takes what the broadcasts' bugs need", () => {
		const bug = {
			...ok,
			bottom: 0.07,
			edge: 0.026,
			place: "left",
			teamColors: { NYK: ["#1d428a", "#f58426"], MIA: ["#000000"] },
			pieces: [
				{
					show: "awayBonus",
					x: 0,
					y: 0,
					w: 6,
					h: 22,
					rotate: -90,
					text: "BONUS",
				},
				{
					show: "homeLogo",
					x: 0,
					y: 0,
					w: 30,
					h: 22,
					zoom: 1.2,
					bonusShift: 6,
				},
				{
					show: "box",
					x: 0,
					y: 0,
					w: 30,
					h: 22,
					background: "home0",
					bonusShift: 6,
					side: "home",
				},
				{ show: "homeScore", x: 0, y: 0, w: 30, h: 22, proportional: true },
				{ show: "period", x: 0, y: 0, w: 20, h: 20, ordinal: "sup" },
				{ show: "clock", x: 0, y: 0, w: 20, h: 20, colon: true },
				{
					show: "shotClock",
					x: 0,
					y: 0,
					w: 20,
					h: 20,
					colon: true,
					low: "#fff",
					lowBackground: "#d3202f",
				},
				{
					show: "awayFouls",
					x: 0,
					y: 0,
					w: 20,
					h: 20,
					text: "FOULS: {n}",
					limit: "FOUL LIMIT",
					bonusShift: -80,
				},
				{
					show: "homeTimeouts",
					x: 0,
					y: 0,
					w: 20,
					h: 4,
					off: "transparent",
					spacing: 2,
				},
				{
					show: "awayTimeouts",
					x: 0,
					y: 0,
					w: 2,
					h: 20,
					rotate: 90,
				},
				{
					show: "awayBonus",
					x: 0,
					y: 0,
					w: 4,
					h: 20,
					stacked: true,
				},
				{
					show: "homeLead",
					x: 0,
					y: 0,
					w: 30,
					h: 6,
					text: "THE DIFF {n}",
				},
				// March Madness's: the seed on a tile as wide as it, the round
				// on two lines when long.
				{
					show: "awayRegion",
					x: 0,
					y: 0,
					w: 40,
					h: 28,
					text: "{poll}",
					background: "rgba(0,0,0,.16)",
					hug: [6.6, 2.6],
				},
				{
					show: "series",
					x: 0,
					y: 0,
					w: 200,
					h: 40,
					letters: 17,
					lines: 2,
					sub: 18,
					subRaise: 3.6,
					ordinal: "small",
				},
			],
		};
		assert.deepStrictEqual(parseScoreBug(bug), bug as unknown);
	});

	test("says what's wrong", () => {
		const bad: [unknown, RegExp][] = [
			[[], /object/],
			[{ ...ok, extra: 1 }, /Unknown field "extra"/],
			[{ ...ok, width: 0 }, /positive/],
			[{ ...ok, span: 2 }, /span/],
			[{ ...ok, place: "top" }, /place/],
			[{ ...ok, pieces: "no" }, /pieces/],
			[{ ...ok, pieces: [{ ...ok.pieces[0], show: "x" }] }, /piece 1: "show"/],
			[{ ...ok, pieces: [{ ...ok.pieces[0], size: "big" }] }, /"size"/],
			[{ ...ok, pieces: [{ ...ok.pieces[0], align: "up" }] }, /"align"/],
			[{ ...ok, pieces: [{ ...ok.pieces[0], foo: 1 }] }, /unknown field/],
			[{ ...ok, pieces: [{ ...ok.pieces[0], upper: "yes" }] }, /"upper"/],
			[{ ...ok, pieces: [{ ...ok.pieces[0], fit: "zoom" }] }, /"fit"/],
			[{ ...ok, pieces: [{ ...ok.pieces[0], ordinal: "big" }] }, /"ordinal"/],
			[{ ...ok, pieces: [{ ...ok.pieces[0], colon: 1 }] }, /"colon"/],
			[{ ...ok, pieces: [{ ...ok.pieces[0], side: "left" }] }, /"side"/],
			[{ ...ok, pieces: [{ ...ok.pieces[0], hug: [1] }] }, /"hug"/],
			[{ ...ok, pieces: [{ ...ok.pieces[0], hug: 2 }] }, /"hug"/],
			[{ ...ok, bottom: "low" }, /"bottom"/],
			[{ ...ok, fonts: [{ name: "A" }] }, /font 1/],
			[{ ...ok, fonts: "A" }, /"fonts"/],
			[{ ...ok, teamColors: ["#000"] }, /"teamColors"/],
			[{ ...ok, teamColors: { MIA: [] } }, /"teamColors" MIA/],
			[{ ...ok, teamColors: { MIA: [1] } }, /"teamColors" MIA/],
			[
				{ ...ok, pieces: [{ show: "clock", x: 0, y: 0, w: 1 }] },
				/"h" is needed/,
			],
		];
		for (const [raw, re] of bad) {
			const out = parseScoreBug(raw);
			assert.strictEqual(typeof out, "string", JSON.stringify(raw));
			assert.match(out as string, re);
		}
	});
});

test("scoreBugPictureIds lists the uploaded pictures", () => {
	assert.deepStrictEqual(scoreBugPictureIds(null), []);
	assert.deepStrictEqual(
		scoreBugPictureIds({
			...ok,
			image: "pic:4",
			pieces: [
				{ show: "image", x: 0, y: 0, w: 1, h: 1, image: "pic:9" },
				{ show: "image", x: 0, y: 0, w: 1, h: 1, image: "https://x/y.png" },
			],
		}),
		["4", "9"],
	);
});

test("scoreBugPictureIds lists the fonts uploaded too", () => {
	assert.deepStrictEqual(
		scoreBugPictureIds({
			...ok,
			fonts: [
				{ name: "A", src: "pic:5" },
				{ name: "B", src: "https://x/b.woff2" },
			],
		}),
		["5"],
	);
});

test("mapScoreBugURLs rewrites every picture and font, dropping what's gone", async () => {
	const bug: ScoreBugStyle = {
		...ok,
		image: "pic:1",
		fonts: [
			{ name: "A", src: "pic:2" },
			{ name: "B", src: "pic:gone" },
		],
		pieces: [
			{ show: "clock", x: 0, y: 0, w: 60, h: 50 },
			{ show: "image", x: 0, y: 0, w: 1, h: 1, image: "pic:gone" },
			{ show: "image", x: 0, y: 0, w: 1, h: 1, image: "pic:3" },
		],
	};
	const out = await mapScoreBugURLs(bug, async (u) =>
		u === "pic:gone" ? undefined : `url-${u}`,
	);
	assert.strictEqual(out.image, "url-pic:1");
	assert.deepStrictEqual(out.fonts, [{ name: "A", src: "url-pic:2" }]);
	assert.deepStrictEqual(out.pieces, [
		bug.pieces[0],
		{ show: "image", x: 0, y: 0, w: 1, h: 1 },
		{ show: "image", x: 0, y: 0, w: 1, h: 1, image: "url-pic:3" },
	]);
	// (The bug itself untouched.)
	assert.strictEqual(bug.image, "pic:1");
});

test("parseScoreBug: a broadcast's lead-in alone, no bug of its own", () => {
	const leadIn = { matchup: { width: 10, height: 2, pieces: [] } };
	const raw = { leadIn };
	assert.deepStrictEqual(parseScoreBug(raw), {
		width: 1,
		height: 1,
		pieces: [],
		leadIn,
	});
	assert.deepStrictEqual(raw, { leadIn });
	assert.isString(parseScoreBug({ pieces: [] }));
});

describe("scoreBugForGame", () => {
	const league = { ...ok, width: 1 };
	const homeBug = { ...ok, width: 2 };
	const awayBug = { ...ok, width: 3 };

	test("your team's broadcast when it plays", () => {
		const teams = [
			{ tid: 1, scoreBug: homeBug },
			{ tid: 2, scoreBug: awayBug },
		];
		assert.deepStrictEqual(scoreBugForGame(league, teams, 2), {
			...awayBug,
			ownTid: 2,
		});
		assert.deepStrictEqual(scoreBugForGame(league, teams, 1), {
			...homeBug,
			ownTid: 1,
		});
	});

	test("the home team's otherwise, then the league's, then the default", () => {
		assert.deepStrictEqual(
			scoreBugForGame(
				league,
				[
					{ tid: 1, scoreBug: homeBug },
					{ tid: 2, scoreBug: awayBug },
				],
				9,
			),
			{ ...homeBug, ownTid: 1 },
		);
		assert.deepStrictEqual(
			scoreBugForGame(league, [{ tid: 1, scoreBug: homeBug }, { tid: 2 }], 2),
			{ ...homeBug, ownTid: 1 },
		);
		assert.strictEqual(
			scoreBugForGame(league, [{ tid: 1 }, { tid: 2 }], 1),
			league,
		);
		assert.strictEqual(
			scoreBugForGame(null, [{ tid: 1 }, { tid: 2 }], 1),
			null,
		);
	});

	test("a broadcast whose bug isn't drawn: the game's own, with its lead-in", () => {
		const leadIn = { matchup: { width: 10, height: 2, pieces: [] } };
		const leadInOnly = { ...ok, pieces: [], leadIn };
		const teams = [{ tid: 1, scoreBug: leadInOnly }, { tid: 2 }];
		const withLeague = scoreBugForGame(league, teams, 9)!;
		assert.deepStrictEqual(withLeague, { ...league, leadIn, ownTid: 1 });
		assert.isTrue(bugDrawn(withLeague));
		const alone = scoreBugForGame(null, teams, 9)!;
		assert.deepStrictEqual(alone, { ...leadInOnly, ownTid: 1 });
		assert.isFalse(bugDrawn(alone));
		const local = localBroadcasts(null, teams, 9)!;
		assert.deepStrictEqual(
			local.bugs.map((b) => b.scoreBug?.leadIn),
			[leadIn, undefined],
		);
	});
});

describe("localBroadcasts", () => {
	const league = { ...ok, width: 1 };
	const homeBug = { ...ok, width: 2 };
	const awayBug = { ...ok, width: 3 };

	test("each team's, home first, on the one scoreBugForGame picks", () => {
		const teams = [
			{ tid: 1, scoreBug: homeBug },
			{ tid: 2, scoreBug: awayBug },
		];
		for (const userTid of [1, 2, 9]) {
			const local = localBroadcasts(league, teams, userTid)!;
			assert.deepStrictEqual(local.bugs, [
				{ tid: 1, scoreBug: { ...homeBug, ownTid: 1 } },
				{ tid: 2, scoreBug: { ...awayBug, ownTid: 2 } },
			]);
			assert.deepStrictEqual(
				local.bugs.find((b) => b.tid === local.tid)!.scoreBug,
				scoreBugForGame(league, teams, userTid),
			);
		}
		assert.strictEqual(localBroadcasts(league, teams, 2)!.tid, 2);
		assert.strictEqual(localBroadcasts(league, teams, 9)!.tid, 1);
	});

	test("a team with no bug of its own: the league's, or the default", () => {
		for (const teams of [
			[{ tid: 1 }, { tid: 2, scoreBug: awayBug }],
			[{ tid: 1, scoreBug: homeBug }, { tid: 2 }],
		]) {
			for (const lg of [league, null]) {
				for (const userTid of [1, 2, 9]) {
					const local = localBroadcasts(lg, teams, userTid)!;
					assert.deepStrictEqual(
						local.bugs.find((b) => b.tid === local.tid)!.scoreBug,
						scoreBugForGame(lg, teams, userTid),
					);
				}
			}
		}
		assert.deepStrictEqual(
			localBroadcasts(null, [{ tid: 1 }, { tid: 2, scoreBug: awayBug }], 2)!
				.bugs,
			[
				{ tid: 1, scoreBug: null },
				{ tid: 2, scoreBug: { ...awayBug, ownTid: 2 } },
			],
		);
	});

	test("nothing to pick when both look the same", () => {
		assert.isUndefined(localBroadcasts(league, [{ tid: 1 }, { tid: 2 }], 1));
		assert.isUndefined(
			localBroadcasts(
				league,
				[
					{ tid: 1, scoreBug: homeBug },
					{ tid: 2, scoreBug: { ...homeBug } },
				],
				1,
			),
		);
		assert.isUndefined(
			localBroadcasts(league, [{ tid: 1, scoreBug: league }, { tid: 2 }], 1),
		);
	});
});

describe("dayText", () => {
	test("the game's weekday, or the words for a game with no date", () => {
		assert.strictEqual(
			dayText("COAST 2 COAST {DAY}", "COAST 2 COAST", "Tuesday"),
			"COAST 2 COAST TUESDAY",
		);
		assert.strictEqual(
			dayText("{Day} Night", undefined, "Sunday"),
			"Sunday Night",
		);
		assert.strictEqual(
			dayText("{DAY} NIGHT BASKETBALL", "NBA ON NBC", undefined),
			"NBA ON NBC",
		);
		// (With nothing said for it, the words around it.)
		assert.strictEqual(
			dayText("PEACOCK NBA {DAY}", undefined, undefined),
			"PEACOCK NBA",
		);
		assert.strictEqual(dayText("NBA TODAY", "x", "Monday"), "NBA TODAY");
		assert.strictEqual(dayText(undefined, "x", undefined), undefined);
	});

	test("takes `undated` and `lowAt`", () => {
		const style = parseScoreBug({
			...ok,
			pieces: [
				{ show: "text", x: 0, y: 0, w: 9, h: 9, text: "{DAY}", undated: "" },
				{ show: "shotClock", x: 0, y: 0, w: 9, h: 9, lowAt: 10 },
			],
		});
		assert.notTypeOf(style, "string");
		assert.strictEqual(
			parseScoreBug({
				...ok,
				pieces: [{ show: "shotClock", x: 0, y: 0, w: 9, h: 9, lowAt: "10" }],
			}),
			'piece 1: "lowAt" should be a number.',
		);
	});
});

describe("leadText", () => {
	const away = { tid: 5, pts: 14 };
	const home = { tid: 7, pts: 12 };
	test("a team's own broadcast shows its own lead, home or away", () => {
		assert.strictEqual(leadText(5, away, home), "+2");
		assert.strictEqual(leadText(7, away, home), "-2");
	});
	test("the home team's lead on any other bug", () => {
		assert.strictEqual(leadText(undefined, away, home), "-2");
		assert.strictEqual(leadText(9, away, home), "-2");
		assert.strictEqual(leadText(5, { ...away, pts: 12 }, home), "0");
	});
});

describe("recordText", () => {
	test("{crec}: a school's conference record, once it has one", () => {
		assert.strictEqual(
			recordText("{rec}, {crec}", { record: "26-2", confRecord: "16-1 Conf" }),
			"26-2, 16-1",
		);
		assert.strictEqual(recordText("{rec}, {crec}", { record: "5-0" }), "5-0");
	});
});

test("a broadcast's bug carries its lead-in, its pictures kept with the bug's", async () => {
	const leadIn = {
		matchup: {
			width: 100,
			height: 20,
			image: "pic:7",
			pieces: [{ show: "logo", x: 0, y: 0, w: 10, h: 10, side: "away" }],
		},
	};
	const bug = { ...ok, leadIn };
	assert.deepStrictEqual(parseScoreBug(bug), bug as unknown);
	assert.match(
		parseScoreBug({ ...ok, leadIn: { opener: leadIn.matchup } }) as string,
		/unknown bar "opener"/,
	);
	const parsed = parseScoreBug(bug) as ScoreBugStyle;
	assert.deepStrictEqual(scoreBugPictureIds(parsed), ["7"]);
	const mapped = await mapScoreBugURLs(parsed, async (u) =>
		u === "pic:7" ? "blob:seven" : u,
	);
	assert.strictEqual(mapped.leadIn?.matchup?.image, "blob:seven");
});
