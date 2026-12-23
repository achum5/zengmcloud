/* global OfflineAudioContext */
// (In the page listen.mjs opens: a worked-out stretch of sound played by the
// game's own engine onto an offline clock.)
import { arenaSoundOf } from "../../src/ui/views/LiveGame/court3d/sound/arena.ts";
import {
	bankBytes,
	loadBank,
} from "../../src/ui/views/LiveGame/court3d/sound/bank.ts";
import { GameSound } from "../../src/ui/views/LiveGame/court3d/sound/engine.ts";

(globalThis as any).playSound = async (
	worked: any,
	keep: string | undefined,
) => {
	const SR = 48000;
	const ctx = new OfflineAudioContext(2, Math.ceil(SR * worked.secs), SR);
	const bank = await loadBank(
		ctx,
		worked.era,
		undefined,
		0,
		"arena",
		arenaSoundOf(worked.night.arena),
	);
	const stems: Record<string, RegExp> = {
		crowd: /^(bed|cheer|roar|groan|ooh|boo|applause|fans|chant)/,
		voices: /^(shout|call|yell|bench)/,
		music: /^(music|organ)/,
	};
	if (keep) {
		for (const slot of [...bank.keys(), ...bank.reels.keys()]) {
			const is =
				keep === "acts"
					? !stems.crowd!.test(slot) &&
						!stems.music!.test(slot) &&
						!stems.voices!.test(slot) &&
						slot !== "court"
					: keep === "floor"
						? !stems.crowd!.test(slot) && !stems.music!.test(slot)
						: (stems[keep] ?? new RegExp(`^${keep}`)).test(slot);
			if (!is) {
				bank.set(slot, []);
				bank.reels.delete(slot);
			}
		}
	}
	const held = bankBytes(bank);
	const g = new GameSound(ctx, ctx.destination, worked.night, worked.era, 0.8);
	g.setBank(bank);
	await g.allIn();
	g.hearAll(worked.film);
	const began = performance.now();
	const buf = await ctx.startRendering();
	const ms = performance.now() - began;
	const L = buf.getChannelData(0);
	const R = buf.getChannelData(1);
	const out = new Int16Array(L.length * 2);
	for (let i = 0; i < L.length; i++) {
		out[2 * i] = Math.max(-1, Math.min(1, L[i]!)) * 32767;
		out[2 * i + 1] = Math.max(-1, Math.min(1, R[i]!)) * 32767;
	}
	let bin = "";
	const bytes = new Uint8Array(out.buffer);
	for (let i = 0; i < bytes.length; i += 0x8000) {
		bin += String.fromCharCode(...bytes.subarray(i, i + 0x8000));
	}
	return { pcm: btoa(bin), ms, held };
};
