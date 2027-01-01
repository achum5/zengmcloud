import {
	type Acting,
	feltOf,
	holdsHimself,
	muchOf,
	newActing,
} from "./acting.ts";
import { isOfficial } from "./crewWho.ts";
import type { CourtTimeline } from "./director.ts";
import { type PlayerState, samePose } from "./evaluate.ts";
import {
	addLook,
	fadeFace,
	feelInto,
	type Stirred,
	styleOf,
} from "./faceLooks.ts";
import { JAW } from "./faceUnits.ts";
import { type Mood, ownMood } from "./mood.ts";
import { type Felt, feltAt } from "./outburst.ts";
import { hash01 } from "./hash01.ts";

// WHAT SHOWS OF IT WITH THE GAME GOING ON (see outburst.ts for what comes
// over him and when; acting.ts for the same over a break and after the
// horn): his face, his head and his shoulders as he feels - the same face
// for the same feeling as anywhere else -, what he looks at for it, a shake
// of his head, a nod, words, a shout. His arms are the play's own layer (see
// evaluate.ts armAt).
//
// Worked out from the moment alone, nothing carried from one frame to the
// next: the same after a cut, in a replay, on every device.

// How it comes on and goes (ms); and his head round to what he looks at, and
// back.
const ON_MS = 380;
const OFF_MS = 900;
// (Out there he shows more of it than sat with it.)
const PLAYS = 1.2;
const TURN_MS = 340;
const BACK_MS = 460;
// How far round his head goes for it (degrees) - and from how far round
// behind him he doesn't try.
const NECK = 68;
const BEHIND = [105, 140] as const;
// A shake of his head (degrees each way, how many a second, how long: ms);
// his nods.
const SHAKE = { deg: 13, hz: 2.1, ms: 1250 } as const;
const NOD = { deg: 9, ms: 420, n: 2 } as const;
const SHOUT = { ms: 950, jaw: 0.8 } as const;
// (An official's face, a man's: up off the floor, feet.)
const FACE_UP = 5.6;

// (What he has for an official: his brows up at him - what, me? -, asking,
// or his teeth.)
const asks = (pid: number) => {
	const h = hash01(pid, 80);
	return h < 0.45 ? "disbelief" : h < 0.7 ? "plead" : "argue";
};
const smooth = (u: number) => (u <= 0 ? 0 : u >= 1 ? 1 : u * u * (3 - 2 * u));
const hump = (u: number) => (u <= 0 || u >= 1 ? 0 : Math.sin(Math.PI * u));

type Kept = {
	act: Acting;
	bears: [number, number, number];
	on: { x: number; y: number; z: number };
	// (Which official it is at, for this one of them.)
	of: Felt | undefined;
	ref: number | undefined;
};
const MOOD: Mood = { joy: 0, fire: 0, soft: 0 };
const STIRRED: Stirred = {
	low: 0,
	hot: 0,
	glad: 0,
	up: 0,
	wound: 0,
	soft: 0,
};

export type Feelings = (
	tl: Pick<CourtTimeline, "tracks">,
	t: number,
	players: PlayerState[],
	crew: readonly PlayerState[],
) => PlayerState[];
export const makeFeelings = (): Feelings => {
	const kept = new Map<number, Kept>();
	const keptOf = (pid: number): Kept => {
		let k = kept.get(pid);
		if (!k) {
			k = {
				act: newActing(),
				bears: [0, 0, 0],
				on: { x: 0, y: 0, z: 0 },
				of: undefined,
				ref: undefined,
			};
			kept.set(pid, k);
		}
		return k;
	};
	const byPid = (all: readonly PlayerState[], pid: number | undefined) => {
		for (let i = 0; i < all.length; i++) {
			if (all[i]!.pid === pid) {
				return all[i];
			}
		}
		return undefined;
	};
	// Where what he looks at is, into his own: whether there is anything
	// there.
	const lookedAt = (
		k: Kept,
		f: Felt,
		st: PlayerState,
		players: readonly PlayerState[],
		crew: readonly PlayerState[],
	): boolean => {
		const { at } = f;
		if (at === undefined) {
			return false;
		}
		if (typeof at === "object") {
			k.on.x = at.x;
			k.on.y = at.y;
			k.on.z = FACE_UP;
			return true;
		}
		let who: PlayerState | undefined;
		if (at === "ref") {
			// (The nearest of them to him as it came over him: him all along.)
			if (k.of !== f) {
				k.of = f;
				k.ref = undefined;
				let near = Infinity;
				for (let i = 0; i < crew.length; i++) {
					const c = crew[i]!;
					const d = Math.hypot(c.x - st.x, c.y - st.y);
					if (isOfficial(c.pid) && d < near) {
						near = d;
						k.ref = c.pid;
					}
				}
			}
			who = byPid(crew, k.ref);
		} else {
			who = byPid(players, at);
		}
		if (!who) {
			return false;
		}
		k.on.x = who.x;
		k.on.y = who.y;
		k.on.z = who.z + FACE_UP;
		return true;
	};
	const shows = (
		f: Felt,
		st: PlayerState,
		t: number,
		players: readonly PlayerState[],
		crew: readonly PlayerState[],
	): PlayerState => {
		const into = t - f.t0;
		const w = smooth(into / ON_MS) * smooth((f.t1 - t) / OFF_MS);
		const k = keptOf(st.pid);
		const { act, bears } = k;
		MOOD.joy = f.joy;
		MOOD.fire = f.fire;
		MOOD.soft = 0;
		feltOf(ownMood(st.pid, MOOD, MOOD), STIRRED);
		// (How far it is over his face, coming on and going: what of it he
		// shows, one look after another - see faceLooks.ts.)
		const face = act.feels;
		const his = styleOf(st.pid);
		face.fill(0);
		feelInto(STIRRED, PLAYS * w, st.pid, t, face);
		act.much = w * muchOf(STIRRED);
		act.good = w * f.joy;
		act.lid = act.blink = act.smile = act.talk = 0;
		act.glad = 1;
		act.grin = 1;
		act.up = 0;
		act.roll = 0;
		holdsHimself(STIRRED, w, bears);
		bears[2] = 0;
		let look = st.look ?? 0;
		// What he looks at for it.
		act.on = undefined;
		if (f.eyes !== undefined && lookedAt(k, f, st, players, crew)) {
			const g = smooth(into / TURN_MS) * smooth((f.eyes - t) / BACK_MS);
			let d =
				((Math.atan2(k.on.y - st.y, k.on.x - st.x) - st.yaw) * 180) / Math.PI;
			d = ((((d + 180) % 360) + 360) % 360) - 180;
			const far = Math.abs(d);
			const can = 1 - smooth((far - BEHIND[0]) / (BEHIND[1] - BEHIND[0]));
			look += (Math.max(-NECK, Math.min(NECK, d)) - look) * g * can;
			// (His eyes first, and back to the play before his head is.)
			if (g > 0.12 && t < f.eyes - 0.6 * BACK_MS && can > 0.5) {
				act.on = k.on;
			}
		}
		switch (f.does) {
			case "shake": {
				const v = (into - 120) / SHAKE.ms;
				const s = hump(v);
				look +=
					SHAKE.deg *
					s *
					Math.sin((2 * Math.PI * SHAKE.hz * (into - 120)) / 1000) *
					(hash01(st.pid, 78) < 0.5 ? -1 : 1);
				act.up -= 4 * s;
				fadeFace(face, 1 - 0.7 * s);
				addLook(face, f.joy > 0 ? "smirk" : "tsk", 0.9 * s, his);
				break;
			}
			case "nod": {
				const n = (into - 150) / NOD.ms;
				if (n > 0 && n < NOD.n) {
					act.up -=
						NOD.deg *
						Math.sin(Math.PI * (n % 1)) ** 2 *
						(1 - 0.3 * Math.floor(n));
				}
				break;
			}
			case "talk": {
				const s = w * smooth(((f.eyes ?? f.t1) - t) / 300);
				act.talk = 0.5 * s;
				fadeFace(face, 1 - 0.55 * s);
				addLook(
					face,
					f.joy > 0 ? "grin" : f.at === "ref" ? asks(st.pid) : "argue",
					0.7 * s,
					his,
				);
				break;
			}
			case "yell": {
				const s = hump(into / SHOUT.ms) ** 0.6;
				fadeFace(face, 1 - s);
				addLook(
					face,
					f.joy > 0 && hash01(st.pid, 79) < 0.4 ? "joyShout" : "roar",
					s,
					his,
				);
				face[JAW] = SHOUT.jaw * f.fire * s;
				act.up += 4 * s;
				break;
			}
		}
		const out: PlayerState = { ...st, act, bears, look };
		samePose(st, out);
		return out;
	};
	return (tl, t, players, crew) => {
		let out = players;
		for (let i = 0; i < players.length; i++) {
			const st = players[i]!;
			const felt = tl.tracks.get(st.pid)?.felt;
			const f = felt && feltAt(felt, t);
			if (!f) {
				continue;
			}
			if (out === players) {
				out = players.slice();
			}
			out[i] = shows(f, st, t, players, crew);
		}
		return out;
	};
};
