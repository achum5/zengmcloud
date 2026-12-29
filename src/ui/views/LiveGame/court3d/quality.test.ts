import { afterEach, assert, beforeEach, describe, test, vi } from "vitest";
import {
	BARE_STEP,
	CALM_MS,
	detailFrame,
	detailNow,
	detailTest,
	LEAN_STEP,
} from "./detail.ts";
import { tellHere } from "./here.ts";
import { buildsWaitingClear } from "./held.ts";
import { memoryTest } from "./memory.ts";
import {
	autoLevel,
	onQuality,
	pageLost,
	QUALITY_LEVELS,
	qualityHere,
	qualityLevel,
	qualityPick,
	setQuality,
} from "./quality.ts";
import { gamesAtOnce } from "./severalGames.ts";

const DAY = 24 * 60 * 60 * 1000;
let kept: Map<string, string>;
const device = ({
	finger = true,
	ua = "Mozilla/5.0 (iPhone; CPU iPhone OS 26_1 like Mac OS X)",
	size = [393, 852],
	gb,
}: {
	finger?: boolean;
	ua?: string;
	size?: [number, number];
	gb?: number;
} = {}) => {
	vi.stubGlobal("matchMedia", () => ({ matches: finger }));
	vi.stubGlobal("navigator", { userAgent: ua, deviceMemory: gb });
	vi.stubGlobal("screen", { width: size[0], height: size[1] });
	setQuality("auto");
};

describe("3D Quality", () => {
	beforeEach(() => {
		kept = new Map();
		vi.stubGlobal("localStorage", {
			getItem: (k: string) => kept.get(k) ?? null,
			setItem: (k: string, v: string) => void kept.set(k, v),
			removeItem: (k: string) => void kept.delete(k),
		});
		vi.useFakeTimers({ toFake: ["Date"] });
	});
	afterEach(() => {
		setQuality("auto");
		vi.useRealTimers();
		vi.unstubAllGlobals();
		setQuality("auto");
		memoryTest.reset();
		detailTest.reset();
	});

	test("picked, it stays; told as it changes", () => {
		device();
		let told = 0;
		const off = onQuality(() => {
			told += 1;
		});
		assert.strictEqual(qualityPick(), "auto");
		for (const level of QUALITY_LEVELS) {
			setQuality(level);
			assert.strictEqual(qualityPick(), level);
			assert.strictEqual(qualityLevel(), level);
		}
		assert.strictEqual(told, QUALITY_LEVELS.length);
		off();
		assert.isFalse(qualityHere().games3d);
		// (Something else kept there: Auto.)
		kept.set("court3dQuality", "toString");
		assert.strictEqual(qualityPick(), "auto");
	});

	test("each level asks no more of a device than the one above it", () => {
		const cost = { climbs: 2, lean: 1, bare: 0 };
		const round = { all: 2, still: 1, none: 0 };
		let before: number[] | undefined;
		for (const level of QUALITY_LEVELS) {
			setQuality(level);
			const q = qualityHere();
			const now = [
				+q.games3d,
				+q.pages3d,
				+q.ahead,
				round[q.arena],
				cost[q.detail],
				q.fps,
			];
			if (before) {
				assert.isTrue(now.every((x, i) => x <= before![i]!));
				assert.isTrue(now.some((x, i) => x < before![i]!));
			}
			before = now;
		}
	});

	test("Auto: a computer at High, a phone by what it is", () => {
		device({ finger: false, gb: 2 });
		assert.strictEqual(autoLevel(), "high");
		device();
		assert.strictEqual(autoLevel(), "high");
		device({ size: [414, 896] });
		assert.strictEqual(autoLevel(), "low");
		device({ size: [667, 375] });
		assert.strictEqual(autoLevel(), "low");
		const ua = "Mozilla/5.0 (Linux; Android 15; Pixel 9)";
		device({ ua, gb: 8 });
		assert.strictEqual(autoLevel(), "high");
		device({ ua, gb: 4 });
		assert.strictEqual(autoLevel(), "medium");
		device({ ua, gb: 2 });
		assert.strictEqual(autoLevel(), "low");
	});

	test("Auto: Ultra Low once its page went twice in a week, for a week", () => {
		device();
		pageLost();
		assert.strictEqual(qualityLevel(), "high");
		vi.setSystemTime(Date.now() + 8 * DAY);
		pageLost();
		assert.strictEqual(qualityLevel(), "high");
		vi.setSystemTime(Date.now() + 2 * DAY);
		pageLost();
		assert.strictEqual(qualityLevel(), "ultraLow");
		// (What its owner picked goes before it.)
		setQuality("medium");
		assert.strictEqual(qualityLevel(), "medium");
		setQuality("auto");
		vi.setSystemTime(Date.now() + 6 * DAY);
		assert.strictEqual(autoLevel(), "high");
	});

	test("a phone's game climbs only at High", () => {
		device();
		buildsWaitingClear();
		for (const [level, step] of [
			["high", undefined],
			["medium", LEAN_STEP],
			["low", LEAN_STEP],
			["ultraLow", BARE_STEP],
		] as const) {
			setQuality(level);
			detailTest.reset();
			detailTest.phone(true);
			const t0 = Math.round(performance.now());
			detailFrame(t0 + CALM_MS + 1000, true);
			if (step) {
				assert.deepEqual(detailNow(), step);
			} else {
				assert.isFalse(detailNow().lean);
			}
		}
	});

	test("3D by itself on an ordinary page at High only", () => {
		for (const level of QUALITY_LEVELS) {
			setQuality(level);
			assert.strictEqual(qualityHere().pages3d, level === "high");
		}
	});

	test("one game at a time, where none is built ahead", () => {
		device({ finger: false });
		tellHere({ coarse: false });
		assert.isAbove(gamesAtOnce(), 1);
		setQuality("medium");
		assert.strictEqual(gamesAtOnce(), 1);
	});
});
