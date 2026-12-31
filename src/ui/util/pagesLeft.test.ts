import { assert, test } from "vitest";
import { createPagesLeft, type PageLeft } from "./pagesLeft.ts";

const page = (path: string, id = "roster"): PageLeft => ({
	Component: undefined,
	data: { path },
	id,
	inputs: {},
	keepPrevOutputKeys: undefined,
	lid: 1,
	path,
});

test("the page left at that address, and only that page", () => {
	const pages = createPagesLeft();
	pages.set(page("/l/1/roster"));
	pages.set(page("/l/1/player/5", "player"));

	const roster = { id: "roster", lid: 1, path: "/l/1/roster" };
	assert.strictEqual(pages.get(roster)?.data.path, "/l/1/roster");
	assert.isDefined(pages.get({ ...roster, path: "/l/1/roster#top" }));

	assert.isUndefined(pages.get({ ...roster, id: "player" }));
	assert.isUndefined(pages.get({ ...roster, lid: 2 }));
	assert.isUndefined(pages.get({ ...roster, path: "/l/1/roster/BOS" }));
});

test("a page opened twice is as it was the last time", () => {
	const pages = createPagesLeft();
	pages.set({ ...page("/l/1/trading_block"), data: { pids: [1] } });
	pages.set(page("/l/1/player/1", "player"));
	pages.set({ ...page("/l/1/trading_block"), data: { pids: [2] } });
	assert.deepStrictEqual(pages.get(page("/l/1/trading_block"))?.data, {
		pids: [2],
	});
});

test("only the last few", () => {
	const pages = createPagesLeft();
	for (let i = 0; i < 8; i++) {
		pages.set(page(`/l/1/player/${i}`));
	}
	const at = (i: number) =>
		pages.get({ id: "roster", lid: 1, path: `/l/1/player/${i}` });
	assert.isUndefined(at(1));
	assert.isDefined(at(2));
	assert.isDefined(at(7));
});

test("a live game isn't kept, only the page it was opened from", () => {
	const pages = createPagesLeft();
	pages.set(page("/l/1/a"));
	pages.set(page("/l/1/b"));
	pages.set(page("/l/1/live_game", "liveGame"));
	assert.isUndefined(pages.get(page("/l/1/a")));
	assert.isDefined(pages.get(page("/l/1/b")));
	assert.isUndefined(pages.get(page("/l/1/live_game", "liveGame")));
});
