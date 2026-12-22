import { expect, test } from "vitest";
import { followed, type SlipPick, without } from "./followed.ts";
import type { Offer } from "./offers.ts";

const offer = (odds: number, line = 210.5): Offer => ({
	key: "tot-1-over",
	market: { type: "gameTotal", gid: 1, side: "over", line },
	odds,
	title: `Over ${line}`,
	sub: "MXC @ ATL",
});
const pick = (change: Partial<SlipPick> = {}): SlipPick => ({
	offer: offer(-110),
	pages: ["book"],
	stake: "",
	...change,
});
const board = (now?: Offer) =>
	new Map(now ? [[now.key, now] as const] : undefined);

test("nothing moved: the same list", () => {
	const picks = [pick()];
	expect(followed(picks, board(offer(-110)), "book")).toBe(picks);
});

test("follows the price and the line, and says what it was", () => {
	const [moved] = followed([pick()], board(offer(-120, 212.5)), "book");
	expect(moved!.offer.title).toBe("Over 212.5");
	expect(moved!.was!.title).toBe("Over 210.5");
	const [again] = followed([moved!], board(offer(-125, 213.5)), "book");
	expect(again!.was!.title).toBe("Over 210.5");
	const [back] = followed([again!], board(offer(-110)), "book");
	expect(back!.was).toBeUndefined();
});

test("closed only by a page that has offered it, and open again when it's back", () => {
	const picks = [pick()];
	expect(followed(picks, board(), "game-2")).toBe(picks);
	const [closed] = followed(picks, board(), "book");
	expect(closed!.closed).toBe(true);
	const [open] = followed([closed!], board(offer(-110)), "game-1");
	expect(open!.closed).toBeUndefined();
	expect(open!.pages).toEqual(["book", "game-1"]);
});

test("a pick that moved while it was going in is off the slip like any other", () => {
	const placed = [pick()];
	const now = followed(placed, board(offer(-120, 212.5)), "book");
	expect(now[0]).not.toBe(placed[0]);
	expect(without(now, placed)).toEqual([]);
});
