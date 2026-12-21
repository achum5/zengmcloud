import { generate } from "facesjs";
import { createElement } from "react";
import { createRoot } from "react-dom/client";
import { flushSync } from "react-dom";
import { assert, test } from "vitest";
import { Face } from "./Face.tsx";

// A face mounted where it can't be seen yet (a tab not shown) is drawn the
// same as one drawn in sight, once it's shown: faces.js places its parts by
// measuring them, so drawn while hidden its eyes, nose and mouth land
// wrong.

const frames = async (n: number) => {
	for (let i = 0; i < n; i += 1) {
		await new Promise((resolve) => requestAnimationFrame(resolve));
	}
};

const mount = (face: ReturnType<typeof generate>, hidden: boolean) => {
	const tab = document.createElement("div");
	tab.style.cssText = `width: 120px; height: 180px; display: ${hidden ? "none" : "block"}`;
	document.body.append(tab);
	flushSync(() => {
		createRoot(tab).render(createElement(Face, { face }));
	});
	return tab;
};

// The drawing, its ids (made its own per drawing, see faceIds.ts) aside.
const drawingOf = (tab: Element) =>
	(tab.querySelector("svg")?.innerHTML ?? "").replace(/-f[\da-z]+\b/g, "");

test("a face mounted hidden is drawn as in sight once it's shown", async () => {
	for (let i = 0; i < 5; i += 1) {
		const face = generate();
		const seen = mount(face, false);
		const hidden = mount(face, true);
		await frames(2);
		// Nothing drawn while it can't be measured.
		assert.strictEqual(drawingOf(hidden), "");

		hidden.style.display = "block";
		await frames(3);
		assert.notStrictEqual(drawingOf(hidden), "");
		assert.strictEqual(drawingOf(hidden), drawingOf(seen));
		seen.remove();
		hidden.remove();
	}
});
