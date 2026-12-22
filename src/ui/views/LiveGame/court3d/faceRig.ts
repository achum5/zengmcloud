// HIS FACE MOVES (see faceLife.ts for what moves it): his head's meshes as
// they were made (see headGeo.ts) are his face at rest, and this moves a
// point of them - on the graphics card, every point of his head, his beard
// and his brows the same way (see gpu/heads3d.ts, gpu/beard3d.ts), so his
// beard goes down with his chin and his brows with his brow:
//
// - HIS JAW turns open on its hinge, in front of his ears (a man's condyle
//   about 28 mm over the line between his lips and 80 behind his front
//   teeth): all of him under the line between his lips across his mouth,
//   none of him over it - his lips come apart there - and, past its
//   corners, his cheeks stretched between, his lower face going with it
//   less and less up toward his ear. Where his lips have come apart, the
//   inside of his mouth: his teeth under his upper lip and over his lower,
//   dark between, his tongue down in it (see FRAG_GLSL rigMouth).
// - HIS SMILE: the corners of his mouth up, out and back, his cheeks up
//   under his eyes (and his lower lids up with them - see faceLife.ts) -
//   so much more for a man drawn grinning, his own smile (see `grin`).
// - THE CORNERS OF HIS MOUTH DOWN and in a little, his lower lip's ends with
//   them: beaten, holding it in.
// - HIS BROWS up (his forehead with them, his upper lids' skin stretched)
//   or drawn down and in between his eyes (a frown) - or their inner ends
//   up and together (sorrow: his, or tears close by), their outer ends
//   where they were.
// - HIS LIDS: his upper lid down over his eyeball (a blink, looking down,
//   a squint) and his lower up a little, each riding on his eyeball - his
//   upper all the way down to his lower, shut.
//
// All in his head's own units (faces.js's, from the middle of his face -
// see headGeo.ts HEAD_MID: across, down, out of his face toward whoever
// looks at him).

// THE SHAPE OF HIS FACE FOR IT, worked out as his head is built (see
// headGeo.ts field): the line between his lips (see faceReal.ts
// closedMouthOf: its middle, half as wide, its tilt and its sag, how far out
// of him his face is there - and his own grin, drawn with his teeth or not);
// the hinge of his jaw; his picture's across and down for a unit of him (on
// the front of him, where his mouth is - see headGeo.ts mesh); each of his
// eyes' openings (see faceReal.ts RealEye: its corners, and its lids' edges
// over and under the line between them at LID_SAMPLES points between them);
// the middle of each of his brows and half as wide.
export const LID_SAMPLES = 8;
export type FaceRig = {
	mouth: {
		x: number;
		y: number;
		z: number;
		half: number;
		tilt: number;
		bow: number;
		grin: number;
		teeth: boolean;
	};
	jaw: { y: number; z: number };
	uv: readonly [number, number];
	lids: {
		inner: readonly [number, number];
		outer: readonly [number, number];
		up: readonly number[];
		low: readonly number[];
	}[];
	brows: { x: number; y: number; half: number }[];
};

// HOW IT MOVES. His jaw: so far round at the most (degrees - a shout, his
// teeth about 40 mm apart); his lips apart over so much of his mouth's
// width from its middle (of half of it), meeting at its corners; past them
// his face goes with his jaw over so much (units, up and down: from his
// mouth's corners, to so far out of them - of half its width), the line
// there rising toward his ear so much for each unit out; none of him over
// his jaw's hinge (from so far over it to so far under it), nor behind it
// (from so far behind it to so far in front: the back of his head and
// neck). A man's hinge so far up from the line between his lips and back
// from his face there (mm: see MM).
export const MM = 400 / 232;
export const RIG = {
	jawMost: 26,
	slit: [0.62, 1.0],
	ramp: [3, 34],
	rampAt: 1.6,
	rise: 0.9,
	over: [10, 40],
	behind: [10, 45],
	hinge: { up: 28 * MM, back: 82 * MM },
	// His smile (at all of it, of half his mouth's width): the corners of
	// his mouth - round them so far across and up and down - out, up and
	// back so far, from so far under them (his lips drawn thinner there, not
	// thicker); his cheeks over them (so far out and up from his mouth's
	// corners, so far round) out, up and forward so far. His own grin (see
	// FaceRig `grin`): all of it, smiling, so much more of it.
	smile: {
		corner: { round: [0.7, 0.75], under: 0.38, move: [0.32, 0.6, -0.12] },
		cheek: {
			at: [0.3, -0.9],
			round: [0.7, 0.5],
			move: [0.06, 0.2, 0.1],
		},
		own: 0.6,
	},
	// The corners of his mouth down (at all of it, as his smile has them -
	// under them more than over them): so far round, out, down and out of
	// him.
	down: { round: [0.6, 0.6], under: 0.18, move: [0.02, 0.2, 0.01] },
	// His brows (units): up at the most so far, his forehead over them going
	// up with them so far up it, his lids' skin under them so far down; over
	// so much of each brow's half-width across. Drawn down in a frown: the
	// inner end of each (so far in from its middle, of its half-width; so
	// far round) down, in and forward so far.
	brow: {
		up: 9,
		over: 55,
		under: 14,
		across: 1.35,
		frown: { at: 0.55, round: 0.7, move: [5, 9, 2] },
		// (Their inner ends up in sorrow, as a frown has them down.)
		sorrow: { at: 0.62, round: 0.75, move: [2.5, -8, 1] },
	},
	// His lids: his lower up so far at the most (of his eye's opening
	// there, from its edge), lifted off his eyeball so much for each unit
	// they move (clear of his cornea).
	lid: { meet: 0.28, lift: 0.06 },
} as const;

// THE NUMBERS FOR THE CARD: what of them is his face's shape (set once he
// is made - see rigShape) and what is his face now (see rigNow), together
// (vec4s: see RIG_GLSL `uRig`).
export const RIG_VEC4 = 17;
export const rigShape = (rig: FaceRig | undefined): Float32Array => {
	const o = new Float32Array(RIG_VEC4 * 4);
	if (!rig) {
		return o;
	}
	const m = rig.mouth;
	o.set([m.x, m.y, m.half, m.bow], 0);
	o.set([m.tilt, m.z, rig.jaw.y, rig.jaw.z], 4);
	o.set([0, 0, rig.uv[0], rig.uv[1]], 12);
	rig.lids.slice(0, 2).forEach((l, i) => {
		o.set([l.inner[0], l.inner[1], l.outer[0], l.outer[1]], (4 + i) * 4);
		o.set(l.up.slice(0, LID_SAMPLES), (6 + i * 4) * 4);
		o.set(l.low.slice(0, LID_SAMPLES), (8 + i * 4) * 4);
	});
	rig.brows.slice(0, 2).forEach((b, i) => {
		o.set([b.x, b.y, b.half], (14 + i) * 4);
	});
	// (His eyes ahead of him.)
	o.set([0, 0, 1], 64);
	return o;
};
// (His face at rest, made once.)
const RESTS = new WeakMap<FaceRig, Float32Array>();
const NO_RIG = rigShape(undefined);
export const rigAtRest = (rig: FaceRig | undefined): Float32Array => {
	if (!rig) {
		return NO_RIG;
	}
	let o = RESTS.get(rig);
	if (!o) {
		o = rigShape(rig);
		RESTS.set(rig, o);
	}
	return o;
};
// HIS FACE NOW (see faceLife.ts FaceNow): his jaw open (0 - 1), his smile
// (his own, more of it as drawn grinning), his brows up (down, under 0) and
// drawn together, his upper lids down (a blink, 1: up, under 0) and his
// lower lids up, his brows' inner ends up in sorrow, the corners of his
// mouth down; into the numbers made by rigShape, his own - and the way
// his eyes look (in his head, see RIG_GLSL: none, ahead of him).
export type FaceMoves = {
	jaw: number;
	smile: number;
	brow: number;
	frown: number;
	lid: number;
	lower: number;
	sorrow: number;
	down: number;
};
export const FACE_AT_REST: FaceMoves = {
	jaw: 0,
	smile: 0,
	brow: 0,
	frown: 0,
	lid: 0,
	lower: 0,
	sorrow: 0,
	down: 0,
};
export const rigNow = (
	shape: Float32Array,
	rig: FaceRig | undefined,
	f: FaceMoves,
	out: Float32Array,
	gaze?: readonly [number, number, number],
) => {
	out.set(shape);
	const grin = rig?.mouth.grin ?? 0;
	out[8] = (Math.max(0, Math.min(1, f.jaw)) * RIG.jawMost * Math.PI) / 180;
	out[9] = Math.max(0, f.smile) * (1 + RIG.smile.own * grin);
	out[10] = Math.max(-1, Math.min(1, f.brow));
	out[11] = Math.max(0, Math.min(1, f.frown));
	out[12] = Math.max(-0.25, Math.min(1, f.lid));
	out[13] = Math.max(0, Math.min(1, f.lower));
	out[59] = Math.max(0, Math.min(1, f.sorrow));
	out[63] = Math.max(0, Math.min(1, f.down));
	if (gaze) {
		out[64] = gaze[0];
		out[65] = gaze[1];
		out[66] = gaze[2];
	}
	return out;
};

const g = (v: number) => (Number.isInteger(v) ? v.toFixed(1) : String(v));
const v3 = (a: readonly number[]) => `vec3(${a.map(g).join(", ")})`;

// ON THE CARD (in each of the programs drawing his head, his beard and his
// brows): `rigged` moves a point of him at rest (side: -1 as it is; 0 or
// 1, as if it were his upper lip's, or his lower's - see rigMouth), and
// `rigTurned` the way it faces, as his jaw turns it; `rigLid` a point of
// a lid (so much of it his lid's, not his face's) as his lids move.
// uRig: 0 his mouth's middle (across, down), half its width, its sag; 1
// its tilt, how far out of him there, his jaw's hinge (down, out); 2 his
// jaw open (radians), his smile, his brows up, his frown; 3 his lids (upper
// down, lower up), his picture across and down a unit; 4-5 each eye's
// corners; 6-13 each eye's lids' edges (upper, lower: LID_SAMPLES each);
// 14-15 each brow's middle and half-width (and beside them: his brows'
// inner ends up, his mouth's corners down); 16 (the heads' own) the way his
// eyes look, in his head.
export const RIG_GLSL = `
uniform vec4 uRig[${RIG_VEC4}];
// (The line between his lips at x, at rest.)
float rigSlit(float x) {
	vec4 m = uRig[0];
	float u = clamp((x - m.x) / max(m.z, 1.0), -1.0, 1.0);
	return m.y + uRig[1].x * (x - m.x) + m.w * (1.0 - u * u);
}
// How much of his jaw's turn a point of him takes.
float rigJawW(vec3 q, float side) {
	vec4 m = uRig[0];
	if (m.z <= 0.0) {
		return 0.0;
	}
	float ax = abs(q.x - m.x) / m.z;
	float d = q.y - rigSlit(q.x) + max(ax - 1.0, 0.0) * m.z * ${g(RIG.rise)};
	float share = 1.0 - smoothstep(${g(RIG.slit[0])}, ${g(RIG.slit[1])}, ax);
	float r = mix(${g(RIG.ramp[0])}, ${g(RIG.ramp[1])}, smoothstep(${g(RIG.slit[0])}, ${g(RIG.rampAt)}, ax));
	float soft = smoothstep(-r, r, d);
	float cut = side < -0.5 ? step(0.0, d) : side;
	return mix(soft, cut, share) *
		smoothstep(uRig[1].z - ${g(RIG.over[0])}, uRig[1].z + ${g(RIG.over[1])}, q.y) *
		smoothstep(uRig[1].w - ${g(RIG.behind[0])}, uRig[1].w + ${g(RIG.behind[1])}, q.z);
}
// (Turned on his jaw's hinge so far: his chin down and back.)
vec3 rigTurn(vec3 p, float a) {
	vec2 r = p.yz - uRig[1].zw;
	float c = cos(a);
	float s = sin(a);
	return vec3(p.x, uRig[1].zw + vec2(r.x * c + r.y * s, r.y * c - r.x * s));
}
vec3 rigTurned(vec3 n, vec3 q) {
	float a = uRig[2].x * rigJawW(q, -1.0);
	float c = cos(a);
	float s = sin(a);
	return vec3(n.x, n.y * c + n.z * s, n.z * c - n.y * s);
}
// (The front of him only: not the back of his head.)
float rigFront(vec3 q) {
	return smoothstep(uRig[1].w - ${g(RIG.behind[0])}, uRig[1].w + ${g(RIG.behind[1])}, q.z);
}
vec3 rigSmile(vec3 q) {
	float k = uRig[2].y;
	float low = uRig[15].w;
	vec4 m = uRig[0];
	if ((k <= 0.0 && low <= 0.0) || m.z <= 0.0) {
		return vec3(0.0);
	}
	vec3 d = vec3(0.0);
	for (int i = 0; i < 2; i++) {
		float sg = i == 0 ? -1.0 : 1.0;
		float cx = m.x + sg * m.z;
		vec2 c = vec2(cx, rigSlit(cx));
		vec2 a = (q.xy - c - vec2(0.0, ${g(RIG.smile.corner.under)} * m.z)) / (m.z * vec2(${g(RIG.smile.corner.round[0])}, ${g(RIG.smile.corner.round[1])}));
		vec3 mv = ${v3(RIG.smile.corner.move)};
		d += exp(-dot(a, a)) * vec3(sg * mv.x, -mv.y, mv.z);
		vec2 b = (q.xy - c - m.z * vec2(sg * ${g(RIG.smile.cheek.at[0])}, ${g(RIG.smile.cheek.at[1])})) /
			(m.z * vec2(${g(RIG.smile.cheek.round[0])}, ${g(RIG.smile.cheek.round[1])}));
		vec3 mc = ${v3(RIG.smile.cheek.move)};
		d += exp(-dot(b, b)) * vec3(sg * mc.x, -mc.y, mc.z);
	}
	d *= k;
	if (low > 0.0) {
		for (int i = 0; i < 2; i++) {
			float sg = i == 0 ? -1.0 : 1.0;
			float cx = m.x + sg * m.z;
			vec2 c = vec2(cx, rigSlit(cx) + ${g(RIG.down.under)} * m.z);
			vec2 a = (q.xy - c) / (m.z * vec2(${g(RIG.down.round[0])}, ${g(RIG.down.round[1])}));
			d += low * exp(-dot(a, a)) * ${v3(RIG.down.move)} * vec3(sg, 1.0, 1.0);
		}
	}
	return d * m.z * rigFront(q);
}
vec3 rigBrows(vec3 q) {
	float up = uRig[2].z;
	float frown = uRig[2].w;
	float sorrow = uRig[14].w;
	if (up == 0.0 && frown <= 0.0 && sorrow <= 0.0) {
		return vec3(0.0);
	}
	vec3 d = vec3(0.0);
	for (int i = 0; i < 2; i++) {
		vec4 b = uRig[14 + i];
		if (b.z <= 0.0) {
			continue;
		}
		float dy = q.y - b.y;
		float fall = dy < 0.0 ? dy / ${g(RIG.brow.over)} : dy / ${g(RIG.brow.under)};
		float along = exp(-fall * fall);
		float ax = (q.x - b.x) / (b.z * ${g(RIG.brow.across)});
		d.y -= up * ${g(RIG.brow.up)} * exp(-ax * ax) * along;
		// (Its inner end: toward the middle of his face.)
		float sg = sign(b.x - uRig[0].x);
		vec2 f = (q.xy - vec2(b.x - sg * ${g(RIG.brow.frown.at)} * b.z, b.y)) / (${g(RIG.brow.frown.round)} * b.z);
		vec3 mv = ${v3(RIG.brow.frown.move)};
		d += frown * exp(-dot(f, f)) * vec3(-sg * mv.x, mv.y, mv.z);
		if (sorrow > 0.0) {
			vec2 h = (q.xy - vec2(b.x - sg * ${g(RIG.brow.sorrow.at)} * b.z, b.y)) / (${g(RIG.brow.sorrow.round)} * b.z);
			d += sorrow * exp(-dot(h, h)) * ${v3(RIG.brow.sorrow.move)} * vec3(-sg, 1.0, 1.0);
		}
	}
	return d * rigFront(q);
}
vec3 rigged(vec3 q, float side) {
	vec3 p = q + rigSmile(q) + rigBrows(q);
	return rigTurn(p, uRig[2].x * rigJawW(q, side));
}
// (The way his eyes look, in his head: see rigNow.)
vec3 rigGaze() {
	vec3 g = uRig[16].xyz;
	return dot(g, g) > 0.25 ? normalize(g) : vec3(0.0, 0.0, 1.0);
}
// HIS LIDS: across his eye i - from its inner corner, so far of the way
// along it, and so far over the line between its corners (units).
vec2 rigEyeAt(int i, vec2 xy) {
	vec4 c = uRig[4 + i];
	vec2 e = c.zw - c.xy;
	float w = max(length(e), 1e-3);
	e /= w;
	vec2 u = vec2(e.y, -e.x);
	u = u.y > 0.0 ? -u : u;
	vec2 r = xy - c.xy;
	return vec2(dot(r, e) / w, dot(r, u));
}
vec2 rigEyeUp(int i) {
	vec4 c = uRig[4 + i];
	vec2 e = normalize(c.zw - c.xy + vec2(1e-6, 0.0));
	vec2 u = vec2(e.y, -e.x);
	return u.y > 0.0 ? -u : u;
}
// (His lid's edge there, its upper or lower, over or under the line.)
float rigLidEdge(int i, int low, float t) {
	int base = 6 + i * 4 + low * 2;
	float f = clamp(t, 0.0, 1.0) * ${g(LID_SAMPLES + 1)} - 1.0;
	int k = int(floor(f));
	float a = f - float(k);
	float s0 = 0.0;
	float s1 = 0.0;
	if (k >= 0 && k < ${LID_SAMPLES}) {
		vec4 v = uRig[base + k / 4];
		int j = k - (k / 4) * 4;
		s0 = j == 0 ? v.x : j == 1 ? v.y : j == 2 ? v.z : v.w;
	}
	int k1 = k + 1;
	if (k1 >= 0 && k1 < ${LID_SAMPLES}) {
		vec4 v = uRig[base + k1 / 4];
		int j = k1 - (k1 / 4) * 4;
		s1 = j == 0 ? v.x : j == 1 ? v.y : j == 2 ? v.z : v.w;
	}
	return mix(s0, s1, a);
}
// (His lids' edges now - upper, lower - over the line between his eye's
// corners, at so far along it: his lower lid up to so far at the most,
// his upper down to his lower, all the way shut.)
vec2 rigLidsNow(int i, float t) {
	float hu = rigLidEdge(i, 0, t);
	float hl = rigLidEdge(i, 1, t);
	float meet = -hl + ${g(RIG.lid.meet)} * (hu + hl);
	float low = -hl + uRig[3].y * (meet + hl);
	return vec2(hu - uRig[3].x * (hu - low), low);
}
int rigEyeOf(vec2 xy) {
	vec4 a = uRig[4];
	vec4 b = uRig[5];
	return distance(xy, (b.xy + b.zw) * 0.5) < distance(xy, (a.xy + a.zw) * 0.5) ? 1 : 0;
}
`;

// THE INSIDE OF HIS MOUTH, where his lips have come apart (mm): his upper
// teeth seen under his upper lip so far down (and so much more at all of
// his smile, his lip drawn up off them), his lower over his lower lip so
// far up - as far as so much of the way across the opening, each; his
// teeth across to so far from its middle (of its half-width), their edges
// curving up so much toward it, going back into the dark of his mouth
// from so far out to so far (so dark there); the gaps between them (his front teeth, then
// the next and his eye teeth: each to so far across) so wide; his tongue
// low behind his lower teeth, so tall in the middle of him at the most (of
// the opening, so much). Their colors (lit as cloth is, at last: see
// gpu/heads3d.ts FRAG): his teeth, under his lip in its shade so much,
// back from it so much less; the dark of his mouth, redder toward his
// lips; his tongue. How far round a lip's edge it is, at the least, when
// a pixel is smaller (units: no sharper than that edge).
export const MOUTH_INSIDE = {
	upper: [4.5, 4.5],
	lower: 2.2,
	reach: [0.45, 0.3],
	across: 0.76,
	curve: 0.3,
	shade: [0.35, 0.75],
	back: 0.4,
	seams: [0.34, 0.6, 0.86],
	seam: 0.35,
	tongue: [5.5, 0.3],
	tooth: [214, 206, 188],
	toothShade: [0.6, 0.72],
	dark: [34, 12, 12],
	lip: [96, 40, 38],
	tongueC: [140, 64, 62],
	soft: 0.35,
} as const;
const u3 = (a: readonly number[]) =>
	`vec3(${a.map((v) => (v / 255).toFixed(4)).join(", ")})`;
const mm = (v: number) => g(Number((v * MM).toFixed(3)));
// ON THE CARD, in the program drawing his head (see gpu/heads3d.ts FRAG),
// after RIG_GLSL: where a pixel of the front of him is, as it is now (p),
// the point of him at rest it shows (q, as it was without his mouth open)
// and how much of it is the inside of his mouth (0 - 1; in `gap`, how far
// in from his upper lip's edge and his lower's, units, and how far across
// from its middle, of its half-width - see rigInside).
export const RIG_MOUTH_GLSL = `
// (The point of him at rest his jaw, turned as it is, has taken to p - as
// if it were his upper lip's (side 0) or his lower's (1), so much of his
// smile moving it: bisected on how much of its turn it took, his lower
// face turned the further the lower it is.)
vec3 rigBack(vec3 p, vec3 s, float side) {
	float a = uRig[2].x;
	float lo = 0.0;
	float hi = 1.0;
	vec3 q = p - s;
	for (int k = 0; k < 10; k++) {
		float w = 0.5 * (lo + hi);
		q = rigTurn(p, -a * w) - s;
		if (rigJawW(q, side) > w) {
			lo = w;
		} else {
			hi = w;
		}
	}
	return q;
}
float rigMouth(vec3 p, inout vec3 q, out vec3 gap, float px) {
	gap = vec3(0.0);
	vec4 m = uRig[0];
	if (uRig[2].x < 1e-3 || m.z <= 0.0) {
		return 0.0;
	}
	float ax = abs(q.x - m.x) / m.z;
	if (ax > ${g(RIG.rampAt)} || abs(q.y - rigSlit(q.x)) > ${g(RIG.ramp[1] + 6)}) {
		return 0.0;
	}
	vec3 s = rigSmile(q);
	vec3 up = rigBack(p, s, 0.0);
	vec3 lo = rigBack(p, s, 1.0);
	float du = up.y - rigSlit(up.x);
	float dl = rigSlit(lo.x) - lo.y;
	q = du <= dl ? up : lo;
	gap = vec3(du, dl, ax);
	// (Inside it, its edges soft - none where his lips don't part.)
	float r = max(px, ${g(MOUTH_INSIDE.soft)});
	return clamp(0.5 + 0.5 * min(du, dl) / r, 0.0, 1.0) * smoothstep(0.0, 2.0 * r, du + dl);
}
// (What is seen of the inside of his mouth there.)
vec3 rigInside(vec3 gap, float px) {
	float du = max(gap.x, 0.0);
	float dl = max(gap.y, 0.0);
	float ax = gap.z;
	float h = du + dl;
	float r = max(px, ${g(MOUTH_INSIDE.soft)});
	float bend = 1.0 - ${g(MOUTH_INSIDE.curve)} * ax * ax;
	float upTo = min((${mm(MOUTH_INSIDE.upper[0])} + ${mm(MOUTH_INSIDE.upper[1])} * clamp(uRig[2].y, 0.0, 1.0)) * bend,
		h * ${g(MOUTH_INSIDE.reach[0])});
	float loTo = min(${mm(MOUTH_INSIDE.lower)} * bend, h * ${g(MOUTH_INSIDE.reach[1])});
	float across = 1.0 - smoothstep(${g(MOUTH_INSIDE.across - 0.16)}, ${g(MOUTH_INSIDE.across)}, ax);
	// (The gaps between his teeth.)
	float mw = uRig[0].z;
	float sx = ax * mw;
	float seam = 1.0 - smoothstep(0.0, r + 0.4, sx);
	${MOUTH_INSIDE.seams
		.map(
			(v) =>
				`seam = max(seam, 1.0 - smoothstep(0.0, r + 0.4, abs(sx - ${g(v)} * mw)));`,
		)
		.join("\n\t")}
	vec3 tooth = ${u3(MOUTH_INSIDE.tooth)} *
		mix(1.0, ${g(MOUTH_INSIDE.back)}, smoothstep(${g(MOUTH_INSIDE.shade[0])}, ${g(MOUTH_INSIDE.shade[1])}, ax)) *
		(1.0 - ${g(MOUTH_INSIDE.seam)} * seam);
	float upper = (1.0 - smoothstep(upTo - r, upTo + r, du)) * across;
	float lower = (1.0 - smoothstep(loTo - r, loTo + r, dl)) * across;
	// (His tongue, low behind his lower teeth.)
	float tt = min(${mm(MOUTH_INSIDE.tongue[0])}, h * ${g(MOUTH_INSIDE.tongue[1])}) * max(1.0 - ax * ax * 1.6, 0.0);
	float tongue = 1.0 - smoothstep(loTo + tt - r, loTo + tt + r, dl);
	vec3 c = mix(${u3(MOUTH_INSIDE.lip)}, ${u3(MOUTH_INSIDE.dark)}, smoothstep(0.0, ${mm(3)}, min(du, dl)));
	c = mix(c, ${u3(MOUTH_INSIDE.tongueC)} * mix(1.0, 0.5, smoothstep(0.2, 0.7, ax)), tongue);
	c = mix(c, tooth * mix(${g(MOUTH_INSIDE.toothShade[0])}, 1.0, smoothstep(0.0, ${mm(2.5)}, du)), upper);
	c = mix(c, tooth * ${g(MOUTH_INSIDE.toothShade[1])}, lower * (1.0 - upper));
	return c;
}
`;
