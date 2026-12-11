import { afterEach, assert, describe, test } from "vitest";
import { inkOfLetters, settleBug } from "./fitText.ts";

// A BONUS MARK BESIDE ITS WORD (see placeMarks): Prime's arrows either side
// of BONUS, drawn in boxes that put the left one into the B - set a space
// clear of the word and centered on its capitals, wherever they were drawn
// and whatever size the bug is shown at.

type Drawn = {
	x: number;
	y: number;
	w: number;
	h: number;
	size: number;
	text: string;
	mark?: boolean;
	when?: string;
};

const holders: HTMLElement[] = [];
afterEach(() => {
	for (const h of holders.splice(0)) {
		h.remove();
	}
});

// A bug's stage as CustomScoreBug lays it out - a px to a unit, shrunk to
// half - its pieces in it.
const stageOf = (pieces: Drawn[]) => {
	const holder = document.createElement("div");
	holder.style.cssText = "position:fixed;left:0;top:0;width:600px;height:120px";
	const stage = document.createElement("div");
	stage.dataset.stage = "";
	stage.style.cssText =
		"position:absolute;left:0;top:0;width:1200px;height:240px;transform-origin:0 0;transform:scale(0.5);line-height:1;font-family:sans-serif;font-weight:700";
	const els = pieces.map((p) => {
		const piece = document.createElement("div");
		piece.dataset.piece = "";
		if (p.when) {
			piece.dataset.when = p.when;
		}
		piece.style.cssText = `position:absolute;left:${p.x}px;top:${p.y}px;width:${p.w}px;height:${p.h}px;display:flex;align-items:center;justify-content:center;font-size:${p.size}px;overflow:hidden;white-space:nowrap`;
		if (p.mark) {
			const bonus = document.createElement("span");
			bonus.dataset.bonus = "";
			bonus.style.cssText =
				"display:flex;align-items:center;justify-content:center;width:100%;height:100%";
			const mark = document.createElement("span");
			mark.dataset.mark = "";
			mark.textContent = p.text;
			bonus.append(mark);
			piece.append(bonus);
		} else {
			piece.textContent = p.text;
		}
		stage.append(piece);
		return piece;
	});
	holder.append(stage);
	document.body.append(holder);
	holders.push(holder);
	return { stage, els };
};

const ink = (el: HTMLElement) => {
	const i = inkOfLetters(el);
	assert.isDefined(i);
	return i!;
};

describe("placeMarks", () => {
	test("arrows either side of BONUS sit a space clear of it, on its capitals", () => {
		// (Prime's boxes: the left arrow's into the word, the right one's
		// clear, both a little low.)
		const { stage, els } = stageOf([
			{ x: 514, y: 118, w: 30, h: 52, size: 34, text: "◂", mark: true },
			{ x: 530, y: 116.5, w: 128, h: 52, size: 30, text: "BONUS" },
			{ x: 658, y: 118, w: 30, h: 52, size: 34, text: "▸", mark: true },
		]);
		settleBug(stage, () => {});
		const [left, word, right] = els.map(ink) as [
			ReturnType<typeof ink>,
			ReturnType<typeof ink>,
			ReturnType<typeof ink>,
		];
		const gapL = word.l - left.r;
		const gapR = right.l - word.r;
		assert.approximately(gapL, word.space, 0.6);
		assert.approximately(gapR, word.space, 0.6);
		assert.isAbove(word.space, 0.15 * word.size);
		for (const mark of [left, right]) {
			assert.approximately((mark.t + mark.b) / 2, word.caps, 0.6);
		}
		// (The word itself stays where it was drawn.)
		assert.strictEqual(els[1]!.style.transform, "");
	});

	test("placed again, it lands in the same place", () => {
		const { stage, els } = stageOf([
			{ x: 514, y: 118, w: 30, h: 52, size: 34, text: "◂", mark: true },
			{ x: 530, y: 116.5, w: 128, h: 52, size: 30, text: "BONUS" },
		]);
		settleBug(stage, () => {});
		const once = els[0]!.style.transform;
		settleBug(stage, () => {});
		assert.notStrictEqual(once, "");
		assert.strictEqual(els[0]!.style.transform, once);
	});

	test("a mark not beside lettering stays where it was drawn", () => {
		const { stage, els } = stageOf([
			// Far along its line...
			{ x: 200, y: 118, w: 30, h: 52, size: 34, text: "◂", mark: true },
			{ x: 530, y: 116.5, w: 128, h: 52, size: 30, text: "BONUS" },
			// ...on another line...
			{ x: 560, y: 20, w: 30, h: 52, size: 34, text: "▸", mark: true },
			// ...or beside words shown only till the bonus.
			{ x: 900, y: 118, w: 30, h: 52, size: 34, text: "▸", mark: true },
			{
				x: 935,
				y: 116.5,
				w: 200,
				h: 52,
				size: 30,
				text: "41-12",
				when: "noBonus",
			},
		]);
		settleBug(stage, () => {});
		assert.strictEqual(els[0]!.style.transform, "");
		assert.strictEqual(els[2]!.style.transform, "");
		assert.strictEqual(els[3]!.style.transform, "");
	});

	test("the word BONUS as a mark, drawn clear of a team's name, is left alone", () => {
		// (ESPN's: a side's BONUS right in its strip, its name well clear.)
		const { stage, els } = stageOf([
			{ x: 60, y: 104, w: 200, h: 64, size: 40, text: "BOS" },
			{ x: 464, y: 104, w: 210, h: 64, size: 33, text: "BONUS", mark: true },
		]);
		settleBug(stage, () => {});
		assert.strictEqual(els[1]!.style.transform, "");
	});
});
