import { afterEach, assert, describe, test, vi } from "vitest";
import { readZip } from "../../../../util/readZip.ts";
import {
	fitted,
	forgetBank,
	joinedWhole,
	loadBank,
	type PackTakes,
} from "./bank.ts";
import { slotOfName } from "./pack.ts";

const deflate = async (raw: Uint8Array<ArrayBuffer>) =>
	new Uint8Array(
		await new Response(
			new Blob([raw])
				.stream()
				.pipeThrough(new CompressionStream("deflate-raw")),
		).arrayBuffer(),
	);

// A zip as a zip tool makes one: each file stored or deflated, the list of
// them at the end.
const zipOf = async (
	files: { name: string; text: string; deflate?: boolean }[],
) => {
	const parts: Uint8Array<ArrayBuffer>[] = [];
	const list: Uint8Array<ArrayBuffer>[] = [];
	const enc = new TextEncoder();
	let at = 0;
	for (const f of files) {
		const name = enc.encode(f.name);
		const raw = enc.encode(f.text);
		const data = f.deflate ? await deflate(raw) : raw;
		const method = f.deflate ? 8 : 0;
		const local = new DataView(new ArrayBuffer(30));
		local.setUint32(0, 0x04034b50, true);
		local.setUint16(8, method, true);
		local.setUint32(18, data.length, true);
		local.setUint32(22, raw.length, true);
		local.setUint16(26, name.length, true);
		const central = new DataView(new ArrayBuffer(46));
		central.setUint32(0, 0x02014b50, true);
		central.setUint16(10, method, true);
		central.setUint32(20, data.length, true);
		central.setUint32(24, raw.length, true);
		central.setUint16(28, name.length, true);
		central.setUint32(42, at, true);
		parts.push(new Uint8Array(local.buffer), name, data);
		list.push(new Uint8Array(central.buffer), name);
		at += 30 + name.length + data.length;
	}
	const listLength = list.reduce((n, x) => n + x.length, 0);
	const end = new DataView(new ArrayBuffer(22));
	end.setUint32(0, 0x06054b50, true);
	end.setUint16(8, files.length, true);
	end.setUint16(10, files.length, true);
	end.setUint32(12, listLength, true);
	end.setUint32(16, at, true);
	return new Blob([
		...parts,
		...list,
		new Uint8Array(end.buffer),
	]).arrayBuffer();
};

// (Enough of an AudioBuffer and its context: a recording's "sound" is one
// sample per byte, at the rate asked.)
class FakeBuffer {
	readonly data: Float32Array[];
	readonly numberOfChannels: number;
	readonly length: number;
	readonly sampleRate: number;
	readonly from: string;
	constructor(ch: number, length: number, sampleRate: number, from = "") {
		this.numberOfChannels = ch;
		this.length = length;
		this.sampleRate = sampleRate;
		this.from = from;
		this.data = Array.from({ length: ch }, () => new Float32Array(length));
	}
	get duration() {
		return this.length / this.sampleRate;
	}
	getChannelData(c: number) {
		return this.data[c]!;
	}
	copyToChannel(x: Float32Array, c: number) {
		this.data[c]!.set(x);
	}
}
const SR = 1000;
const ctx = {
	sampleRate: SR,
	createBuffer: (ch: number, len: number, sr: number) =>
		new FakeBuffer(ch, len, sr),
	decodeAudioData: async (data: ArrayBuffer) => {
		const text = new TextDecoder().decode(data);
		const [from, secs] = text.split(":");
		return new FakeBuffer(1, Math.round(Number(secs) * SR), SR, from);
	},
} as unknown as BaseAudioContext;
const bytes = (text: string) => new TextEncoder().encode(text).buffer;

describe("game sound: sound packs", () => {
	afterEach(() => {
		vi.unstubAllGlobals();
	});

	test("a file's sound and take from its name", () => {
		assert.deepEqual(slotOfName("cheer-0.mp3"), { slot: "cheer", take: 0 });
		assert.deepEqual(slotOfName("Pack/CHEER_2.wav"), {
			slot: "cheer",
			take: 2,
		});
		assert.deepEqual(slotOfName("cheer 10.m4a"), { slot: "cheer", take: 10 });
		assert.deepEqual(slotOfName("whistlelong.mp3"), {
			slot: "whistleLong",
			take: 0,
		});
		assert.deepEqual(slotOfName("bed1.mp3"), { slot: "bed1", take: 0 });
		assert.deepEqual(slotOfName("bed1-2.mp3"), { slot: "bed1", take: 2 });
		assert.deepEqual(slotOfName("bed12.mp3"), { slot: "bed1", take: 2 });
		assert.deepEqual(slotOfName("organSting1"), {
			slot: "organSting",
			take: 1,
		});
		assert.isUndefined(slotOfName("SOURCES.md"));
		assert.isUndefined(slotOfName("bed.mp3"));
		assert.isUndefined(slotOfName("crowd-1.mp3"));
	});

	test("a zip's files, stored or deflated, folders left out", async () => {
		const zip = await zipOf([
			{ name: "pack/", text: "" },
			{ name: "pack/cheer-0.mp3", text: "stored one" },
			{ name: "pack/bed2.mp3", text: "deflated ".repeat(50), deflate: true },
			{ name: "__MACOSX/pack/._bed2.mp3", text: "junk" },
		]);
		const files = await readZip(zip, (name) => !name.includes("__MACOSX"));
		assert.deepEqual(
			files.map((f) => [f.name, new TextDecoder().decode(f.data)]),
			[
				["pack/cheer-0.mp3", "stored one"],
				["pack/bed2.mp3", "deflated ".repeat(50)],
			],
		);
	});

	test("not a zip", async () => {
		let failed = false;
		try {
			await readZip(bytes("just some text, long enough to look at"));
		} catch {
			failed = true;
		}
		assert.isTrue(failed);
	});

	test("one channel, no longer than the most, dying away where cut", () => {
		const buf = new FakeBuffer(2, 3 * SR, SR);
		buf.getChannelData(0).fill(1);
		buf.getChannelData(1).fill(0.5);
		const out = fitted(ctx, buf as unknown as AudioBuffer, 2, true);
		assert.strictEqual(out.numberOfChannels, 1);
		assert.strictEqual(out.length, 2 * SR);
		const y = out.getChannelData(0);
		assert.closeTo(y[0]!, 0.75, 1e-6);
		assert.closeTo(y[SR]!, 0.75, 1e-6);
		assert.closeTo(y.at(-1)!, 0, 1e-6);
		// (One already mono and short enough: as it was.)
		const mono = new FakeBuffer(1, SR, SR);
		assert.strictEqual(
			fitted(ctx, mono as unknown as AudioBuffer, 2, true) as unknown,
			mono,
		);
	});

	test("a pack's loop goes round on all of it", () => {
		const buf = new FakeBuffer(1, 4 * SR, SR);
		const out = joinedWhole(ctx, buf as unknown as AudioBuffer);
		assert.strictEqual(out.length, 3.5 * SR);
	});

	test("the pack's recordings in place of the game's, the rest the game's", async () => {
		vi.stubGlobal("fetch", async (url: string) => {
			const name = url.split("/").at(-1)!.split(".")[0]!;
			return new Response(`site ${name}:2`);
		});
		const pack: PackTakes = {
			id: 1,
			takes: new Map([
				["cheer", [bytes("pack cheer a:3"), bytes("pack cheer b:3")]],
				["dribble", [bytes("pack dribble:1")]],
				["bed2", [bytes("pack bed2:20")]],
				// (A loop past the most held: cut there.)
				["musicBreak", [bytes("pack music:300")]],
			]),
		};
		const bank = await loadBank(ctx, "system", pack, 0.5);
		const from = (slot: Parameters<typeof bank.get>[0]) =>
			bank.get(slot)?.map((b) => (b as unknown as FakeBuffer).from);
		assert.deepEqual(from("cheer"), ["pack cheer a", "pack cheer b"]);
		assert.deepEqual(from("dribble"), ["pack dribble"]);
		// The loose ball's hops are the dribble's: the pack's too.
		assert.strictEqual(bank.get("floor")![0], bank.get("dribble")![0]);
		// A pack's loop: all of it, but for its join.
		assert.strictEqual(bank.get("bed2")![0]!.length, 19.5 * SR);
		assert.strictEqual(bank.get("musicBreak")![0]!.length, 45 * SR);
		// Sounds it hasn't: the game's own (its loop as the game cuts it).
		assert.deepEqual(
			bank.reels.get("roar")?.up.map((b) => (b as unknown as FakeBuffer).from),
			["site roar-5", "site roar-6"],
		);
		// (The crowd's own layers in pieces - not the one the pack has.)
		assert.deepEqual(
			[...bank.reels.keys()].filter((slot) => slot.startsWith("bed")).sort(),
			["bed0", "bed1"],
		);
		const { up, load, n } = bank.reels.get("bed0")!;
		assert.strictEqual((up[0] as unknown as FakeBuffer).from, "site bed0-12");
		assert.strictEqual(
			((await load(n - 1)) as unknown as FakeBuffer).from,
			"site bed0-23",
		);
		assert.isUndefined(bank.get("organ"));
		forgetBank();
	});
});
