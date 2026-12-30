import { assert, beforeEach, test } from "vitest";
import { installTaps } from "./taps.ts";

installTaps();

let clicked: string[] = [];

beforeEach(() => {
	clicked = [];
	document.body.innerHTML = `
		<button id="button"><span id="inside">Go</span></button>
		<button id="off" disabled>Off</button>
		<label id="label"><input id="box" type="checkbox"> Box</label>
		<input id="text">
		<a id="out" href="https://example.com/">Out</a>
		<button id="native" data-native-tap>Native</button>
	`;
	for (const el of document.body.querySelectorAll("[id]")) {
		el.addEventListener("click", (event) => {
			if (event.target === el) {
				clicked.push(el.id);
			}
		});
	}
});

const fire = (type: string, id: string, x = 10, y = 10) => {
	const target = document.getElementById(id)!;
	const touch = new Touch({ identifier: 1, target, clientX: x, clientY: y });
	const event = new TouchEvent(type, {
		bubbles: true,
		cancelable: true,
		touches: type === "touchend" ? [] : [touch],
		changedTouches: [touch],
	});
	target.dispatchEvent(event);
	return event;
};

const wait = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));

test("a tap is a click as the finger lifts, and the browser sends no other", () => {
	fire("touchstart", "inside");
	const end = fire("touchend", "inside");
	assert.deepStrictEqual(clicked, ["inside"]);
	assert.isTrue(end.defaultPrevented);
});

test("what a finger is on shows it, until just after it lifts", async () => {
	const button = document.getElementById("button")!;
	fire("touchstart", "inside");
	assert.isFalse(button.hasAttribute("data-pressed"));
	await wait(100);
	assert.isTrue(button.hasAttribute("data-pressed"));
	fire("touchend", "inside");
	await wait(250);
	assert.isFalse(button.hasAttribute("data-pressed"));
});

test("a label's checkbox flips once", () => {
	const box = document.getElementById("box") as HTMLInputElement;
	fire("touchstart", "label");
	fire("touchend", "label");
	assert.isTrue(box.checked);
	fire("touchstart", "box");
	fire("touchend", "box");
	assert.isFalse(box.checked);
});

test("a drag isn't a tap", async () => {
	fire("touchstart", "button");
	fire("touchmove", "button", 10, 40);
	const end = fire("touchend", "button", 10, 40);
	assert.deepStrictEqual(clicked, []);
	assert.isFalse(end.defaultPrevented);
});

test("left to the browser: text, links out, opted out, disabled, a touch somebody took", () => {
	for (const id of ["text", "out", "native", "off"]) {
		fire("touchstart", id);
		assert.isFalse(fire("touchend", id).defaultPrevented, id);
	}
	document
		.getElementById("button")!
		.addEventListener("touchend", (event) => event.preventDefault());
	fire("touchstart", "button");
	fire("touchend", "button");
	assert.deepStrictEqual(clicked, []);
});

test("while typing, the browser's own tap, which closes the keyboard", () => {
	document.getElementById("text")!.focus();
	fire("touchstart", "button");
	assert.isFalse(fire("touchend", "button").defaultPrevented);
});
