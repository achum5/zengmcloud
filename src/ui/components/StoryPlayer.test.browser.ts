import { createElement } from "react";
import { createRoot, type Root } from "react-dom/client";
import { flushSync } from "react-dom";
import { afterEach, assert, beforeEach, test } from "vitest";
import { StoryPlayer } from "./StoryPlayer.tsx";

// A story's links are followed by the game's router, which listens for clicks
// on the document: one the story kept to itself was a load of the whole game
// again. And only a click round the story closes it, or a link followed.

let root: Root;
let closed: number;
let heard: { href: string | undefined; prevented: boolean }[];

// (Where the router listens. The page isn't really left.)
const onDocumentClick = (event: MouseEvent) => {
	const link = event
		.composedPath()
		.find((el) => el instanceof HTMLAnchorElement);
	heard.push({
		href: link?.getAttribute("href") ?? undefined,
		prevented: event.defaultPrevented,
	});
	event.preventDefault();
};

beforeEach(() => {
	closed = 0;
	heard = [];
	const div = document.createElement("div");
	document.body.append(div);
	root = createRoot(div);
	document.addEventListener("click", onDocumentClick);
	const draw = (open: boolean) => {
		root.render(
			open
				? createElement(StoryPlayer, {
						title: "Story",
						empty: "None",
						slides: ["one", "two"].map((key) => ({
							key,
							body: createElement(
								"div",
								{ id: key },
								createElement("a", { href: "/l/1/player/1" }, "Player"),
								createElement(
									"a",
									{ href: "/l/1/player/2", target: "_blank" },
									"New tab",
								),
							),
							actions: createElement(
								"a",
								{ href: "/l/1/game_log/ATL/2026/1", id: "box" },
								"Box score",
							),
						})),
						onClose: () => {
							closed += 1;
							draw(false);
						},
					})
				: null,
		);
	};
	flushSync(() => draw(true));
});

afterEach(() => {
	document.removeEventListener("click", onDocumentClick);
	root.unmount();
	document.body.innerHTML = "";
});

const click = async (selector: string) => {
	const el = document.querySelector<HTMLElement>(selector)!;
	const box = el.getBoundingClientRect();
	el.dispatchEvent(
		new MouseEvent("click", {
			bubbles: true,
			cancelable: true,
			composed: true,
			clientX: box.right - 1,
			clientY: box.top + 1,
		}),
	);
	await new Promise((resolve) => setTimeout(resolve, 20));
};

test("a link by the cross reaches the router, the story closed behind it", async () => {
	await click("#box");
	assert.deepStrictEqual(heard, [
		{ href: "/l/1/game_log/ATL/2026/1", prevented: false },
	]);
	assert.strictEqual(closed, 1);
	assert.strictEqual(document.querySelector(".sr-story"), null);
});

test("so does one on a slide; one to a new tab leaves the story up", async () => {
	await click('#one a[target="_blank"]');
	assert.strictEqual(closed, 0);
	assert.notStrictEqual(document.querySelector("#one"), null);
	await click("#one a");
	assert.deepStrictEqual(
		heard.map((h) => h.href),
		["/l/1/player/2", "/l/1/player/1"],
	);
	assert.strictEqual(closed, 1);
});

test("a tap on the story turns it, one round it closes it", async () => {
	await click(".sr-head-title");
	assert.strictEqual(closed, 0);
	assert.notStrictEqual(document.querySelector("#two"), null);
	await click(".sr-backdrop");
	assert.strictEqual(closed, 1);
});
