import type { V3 } from "./poses.ts";

// A PHOTOGRAPHER'S CAMERA, AS HE HOLDS IT (the camera itself - see
// gpu/gear.ts, tools/court3d-arena/gear.py): up to his right eye, his right
// hand round its grip with a finger on the shutter, his left palm up under
// the lens holding it level; or down, hung from his right hand. Points of
// the camera in its own frame (feet: forward along the lens, to its left,
// up - its middle the lens's mount), as gear.py builds it.
export const CAM_EYE: V3 = { f: -0.325, s: 0, u: 0.155 };
// His wrists: the right's at the bottom of the grip, behind it, the hand up
// round it; the left's under the lens, behind his palm.
export const CAM_WRIST_R: V3 = { f: -0.11, s: -0.3, u: -0.22 };
export const CAM_WRIST_L: V3 = { f: 0.14, s: -0.01, u: -0.25 };
// The way each hand's fingers go from its wrist (his frame, the camera
// level and the way he faces); how far each elbow swings out (degrees).
export const CAM_FINGERS_R: V3 = { f: 0.45, s: 0.2, u: 0.85 };
export const CAM_FINGERS_L: V3 = { f: 0.9, s: -0.15, u: 0.3 };
export const CAM_FLARE_R = 35;
export const CAM_FLARE_L = 5;
// His right eye, from the middle of his head (radii of it: forward, to his
// left, up).
export const EYE_OF_HEAD: V3 = { f: 0.88, s: -0.32, u: -0.08 };

// Down on one knee between shots, the camera rested on his raised thigh
// (his left): so far along it from his hip to his knee, its bottom (so far
// under its middle) on the top of it, its lens tipped down (degrees) over
// his knee; his left hand laid on top of its lens, there (the camera's
// frame), its fingers down over it.
export const CAM_ON_THIGH = 0.4;
export const CAM_UNDER = 0.37;
export const CAM_LAP_DOWN = 14;
export const CAM_REST_L: V3 = { f: 0.36, s: 0.05, u: 0.13 };
export const CAM_REST_FINGERS_L: V3 = { f: 0.7, s: -0.2, u: -0.65 };
// Hung from his right hand, not held up at all (a man stood about): tipped
// down so far.
export const CAM_HUNG_DOWN = 60;

// Where the camera's middle is, rested on his thigh (`hip` to `knee`, so
// thick).
export const lapAt = (hip: V3, knee: V3, thighR: number): V3 => ({
	f: hip.f + (knee.f - hip.f) * CAM_ON_THIGH,
	s: hip.s + (knee.s - hip.s) * CAM_ON_THIGH,
	u: hip.u + (knee.u - hip.u) * CAM_ON_THIGH + thighR + CAM_UNDER,
});

// The camera's way down (degrees), as much up to his eye (`up`) and rested
// on his knee (`lap`) as he is.
export const cameraDown = (up: number, lap: number): number =>
	CAM_LAP_DOWN * lap + CAM_HUNG_DOWN * Math.max(0, 1 - up - lap);

// A point of the camera, its frame, in his: its lens tipped down `down`
// degrees, the way he faces; `at` where its middle is.
export const camPoint = (at: V3, down: number, p: V3): V3 => {
	const a = (down * Math.PI) / 180;
	const c = Math.cos(a);
	const sn = Math.sin(a);
	return {
		f: at.f + p.f * c + p.u * sn,
		s: at.s + p.s,
		u: at.u - p.f * sn + p.u * c,
	};
};

// Where a point of the camera is, his frame, up to his eye (its lens level,
// the way he faces): `eye` his eye.
export const atEye = (eye: V3, p: V3): V3 => ({
	f: eye.f + p.f - CAM_EYE.f,
	s: eye.s + p.s - CAM_EYE.s,
	u: eye.u + p.u - CAM_EYE.u,
});
