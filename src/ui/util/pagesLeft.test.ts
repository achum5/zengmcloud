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

test("the page left at that place in the history, and only that page", () => {
	const pages = createPagesLeft();
	pages.set(1, page("/l/1/roster"));
	pages.set(2, page("/l/1/player/5", "player"));

	const roster = { id: "roster", lid: 1, path: "/l/1/roster" };
	assert.strictEqual(pages.get(1, roster)?.data.path, "/l/1/roster");
	assert.isDefined(pages.get(1, { ...roster, path: "/l/1/roster#top" }));

	assert.isUndefined(pages.get(2, roster));
	assert.isUndefined(pages.get(1, { ...roster, lid: 2 }));
	assert.isUndefined(pages.get(1, { ...roster, path: "/l/1/roster/BOS" }));
});

test("only the last few", () => {
	const pages = createPagesLeft();
	for (let i = 0; i < 8; i++) {
		pages.set(i, page(`/l/1/player/${i}`));
	}
	const at = (i: number) =>
		pages.get(i, { id: "roster", lid: 1, path: `/l/1/player/${i}` });
	assert.isUndefined(at(1));
	assert.isDefined(at(2));
	assert.isDefined(at(7));
});

test("a live game isn't kept, only the page it was opened from", () => {
	const pages = createPagesLeft();
	pages.set(0, page("/l/1/a"));
	pages.set(1, page("/l/1/b"));
	pages.set(2, page("/l/1/live_game", "liveGame"));
	assert.isUndefined(pages.get(0, page("/l/1/a")));
	assert.isDefined(pages.get(1, page("/l/1/b")));
	assert.isUndefined(pages.get(2, page("/l/1/live_game", "liveGame")));
});
