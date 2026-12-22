import { assert, describe, test } from "vitest";
import {
	awardNews,
	draftNews,
	headAndRest,
	listOf,
	lotteryNews,
	lotteryPickIn,
	plainText,
	pollNews,
	settledIn,
	settledNews,
	streakNews,
	type AwardFact,
} from "./newsStories.ts";

const man = (pid: number, value = 60) => ({
	pid,
	name: `Man ${pid}`,
	value,
	tid: pid % 30,
});
const award = (pid: number, text: string, value?: number): AwardFact => ({
	text: `Man ${pid} (ATL) ${text}`,
	p: man(pid, value),
});
const kings = { tid: 1, name: "Kings" };
const duke = { tid: 100001, name: "Duke", college: true };

describe("worker/util/newsStories", () => {
	test("a list says how many more there are, never just one", () => {
		const names = ["A", "B", "C", "D", "E", "F"];
		assert.strictEqual(listOf(names.slice(0, 1)), "A");
		assert.strictEqual(listOf(names.slice(0, 5)), "A, B, C, D and E");
		assert.strictEqual(listOf(names), "A, B, C, D and 2 others");
	});

	test("an event's text as a headline and the rest", () => {
		assert.deepStrictEqual(
			headAndRest(
				plainText('The <a href="/x">Kings</a> are moving. They leave now.'),
			),
			{ headline: "Kings are moving", detail: "They leave now." },
		);
		assert.deepStrictEqual(headAndRest("Tim Hardaway Jr. Day is today."), {
			headline: "Tim Hardaway Jr. Day is today",
		});
	});

	test("a streak is told at round numbers only", () => {
		const told = (won: boolean) =>
			Array.from({ length: 21 }, (_, n) => n).filter(
				(n) => streakNews(kings, won, n, "20-4") !== undefined,
			);
		assert.deepStrictEqual(told(true), [7, 10, 15, 20]);
		assert.deepStrictEqual(told(false), [8, 12, 15, 20]);
		assert.strictEqual(
			streakNews(kings, true, 10, "20-4")!.headline,
			"Kings win 10th straight",
		);
	});

	test("a night's clinches are one story", () => {
		const action = settledIn("The Kings have clinched a playoffs spot.")!;
		assert.strictEqual(
			settledNews(action, [kings, { tid: 2, name: "Heat" }]).headline,
			"Kings and Heat clinch playoff spots",
		);
		assert.isUndefined(settledIn("The Kings beat the Heat."));
	});

	test("an award night: each man's own, a team of them one story", () => {
		const news = awardNews(
			[
				award(1, "won the Most Valuable Player award."),
				award(2, "won the Rookie of the Year award."),
				award(3, "made the 2nd Team All-League.", 80),
				award(1, "made the 1st Team All-League.", 75),
				award(4, "made the 1st Team All-League.", 70),
				award(1, "led the league in scoring."),
				award(5, "led the league in assists."),
			],
			{ confs: [], key: "x" },
		);
		assert.deepStrictEqual(
			[...news].sort((a, b) => b.weight - a.weight).map((x) => x.headline),
			[
				"Man 1 wins MVP",
				"Man 2 wins Rookie of the Year",
				"All-League teams announced",
				"Season's statistical leaders",
			],
		);
		// (The first team's men are the ones named, the best of them first.)
		assert.strictEqual(
			news.find((x) => x.headline === "All-League teams announced")!.detail,
			"Man 1, Man 4 and 1 more",
		);
	});

	test("the draft: the first picks and your own, the rest in one", () => {
		const news = draftNews(
			Array.from({ length: 30 }, (_, i) => ({
				p: man(i + 1),
				club: { tid: i, name: `Club ${i}` },
				round: 1,
				pick: i + 1,
			})),
			(tid) => tid === 20,
		);
		assert.deepStrictEqual(
			news.map((x) => x.headline),
			[
				"Club 0 take Man 1 at No. 1",
				"Club 1 take Man 2 at No. 2",
				"Club 2 take Man 3 at No. 3",
				"Club 20 take Man 21 at No. 21",
				"Picks 4 to 10 in the draft",
			],
		);
	});

	test("the lottery is one story, its winner's", () => {
		assert.strictEqual(
			lotteryPickIn("The Kings moved up and will select 1st overall."),
			1,
		);
		const news = lotteryNews([
			{ pick: 2, club: { tid: 2, name: "Heat" } },
			{ pick: 1, club: kings },
		])!;
		assert.strictEqual(news.headline, "Kings win draft lottery");
		assert.strictEqual(news.detail, "2. Heat");
	});

	test("a poll with the same No. 1 is told by who's climbing", () => {
		const base = { day: 40, top: [duke], before: duke.tid };
		const uk = { tid: 100002, name: "Kentucky", college: true };
		const said = (x: Partial<Parameters<typeof pollNews>[0]>) =>
			pollNews({ ...base, ...x })!.headline;
		assert.strictEqual(said({}), "Duke stays No. 1 in Top 25");
		assert.strictEqual(
			said({ climber: { club: uk, from: 14, to: 6 } }),
			"Kentucky climbs 8 spots to No. 6 in Top 25",
		);
		assert.strictEqual(
			said({ climber: { club: uk, to: 18 } }),
			"Kentucky enters Top 25 at No. 18",
		);
		assert.strictEqual(
			said({ before: uk.tid, climber: { club: uk, from: 14, to: 6 } }),
			"Duke takes over at No. 1 in Top 25",
		);
	});
});
