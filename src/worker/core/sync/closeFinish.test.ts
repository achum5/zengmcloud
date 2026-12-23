import { assert, describe, test } from "vitest";
import { clockGame } from "../../../common/clockGame.ts";
import { closeFinish, closeFinishText } from "./closeFinish.ts";

const TIP = 1_800_000_000_000;
const REGULATION = [720, 1440, 2160, 2880];

const game = (
	scoring: number[],
	{ msPerMinute = 60_000, periodEnds = REGULATION } = {},
) =>
	clockGame({
		onClock: { tipAt: TIP, msPerMinute },
		scoring,
		periodEnds,
		numPeriods: 4,
	} as any)!;

const teams = [
	{ tid: 0, region: "Dallas", name: "Mavericks" },
	{ tid: 1, region: "Boston", name: "Celtics" },
	{ tid: 2, region: "Los Angeles", name: "Lakers" },
	{ tid: 3, region: "Los Angeles", name: "Clippers" },
];
const text = (
	close: ReturnType<typeof closeFinish>,
	scoring: number[],
	tid: number,
	home = 0,
) =>
	closeFinishText(
		close!,
		scoring,
		{
			gid: 1,
			teams: [{ tid: home }, { tid: 1 }],
			scorers: scoring.filter((_, i) => i % 3 === 0).map((_, i) => i * 2),
		} as any,
		tid,
		teams,
		(pid) => `Man${pid}`,
	);

describe("closeFinish", () => {
	test("in life's time: two minutes and ten seconds left", () => {
		// Dallas by one; and then a run nobody is told of.
		const scoring = [100, 0, 90, 200, 1, 89, 2800, 1, 12];
		const close = closeFinish(game(scoring))!;
		assert.strictEqual(close.left, 130);
		assert.deepEqual(close.pts, [90, 89]);
		assert.deepEqual(text(close, scoring, 1), {
			title: "Down 1 in Dallas, 2:10 left",
			body: "Mavericks 90, Celtics 89. Man1 has 89. Tap to watch the finish.",
		});
		assert.strictEqual(
			text(close, scoring, 0).title,
			"Up 1 against Boston, 2:10 left",
		);
		// (Two teams there.)
		assert.strictEqual(
			text(close, scoring, 1, 2).title,
			"Down 1 at the Lakers, 2:10 left",
		);
	});

	test("on a fast clock, a minute to watch it", () => {
		const fast = game([100, 0, 90, 200, 1, 88], { msPerMinute: 3636 });
		const close = closeFinish(fast)!;
		assert.isAbove(close.left!, 400);
		assert.approximately(fast.endsAt - close.at, 60_000, 500);
	});

	test("too fast to watch, or not close: nothing", () => {
		assert.isUndefined(
			closeFinish(game([1, 0, 9, 2, 1, 9], { msPerMinute: 900 })),
		);
		assert.isUndefined(closeFinish(game([1, 0, 20, 2, 1, 9])));
	});

	test("not close, and then overtime", () => {
		const scoring = [1, 0, 100, 2, 1, 92, 2870, 1, 8, 2900, 1, 2];
		const close = closeFinish(
			game(scoring, { periodEnds: [...REGULATION, 3180] }),
		)!;
		assert.deepInclude(close, { left: undefined, pts: [100, 100] });
		assert.deepEqual(text(close, scoring, 1), {
			title: "Overtime in Dallas",
			body: "Celtics 100, Mavericks 100. Man1 has 92. Tap to watch the finish.",
		});
	});
});
