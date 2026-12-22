import { useEffect, useRef, type RefObject } from "react";
import { ballChannel, ballLeather } from "./gameBall.ts";
import { lightness, rgbOf } from "./figure.ts";
import {
	logoRefused,
	logoTexture,
	type OpenBall,
	type OpenGl,
	openDraw,
	openDrop,
	openGlOnto,
	turnOf,
	type V3,
} from "./leadInBall.ts";
import { OPEN_HOLD } from "./leadIn.ts";
import { FRAME_GAP_MS, slotOf } from "./pace.ts";
import { logLine } from "./runLog.ts";

// THE LEAD-IN'S OPEN (see LeadIn.tsx; its time, leadIn.ts): the game ball,
// filling the picture as the camera pulls back off it, the broadcast's
// title by it; then the set splits into the two teams' colors and each
// team's ball comes in turning, its logo printed on it, in its colors,
// to sit over the glossy floor with its name under it. Drawn on a graphics
// card of its own (leadInBall.ts): the real ball, not a drawing of one.
// FLAT (while a phone builds the game - see BuildShow.tsx: no graphics card
// taken up beside the builder): on the page alone - the title over the dark
// set, then the set split into the two teams' colors and each team's logo
// in from its side, where its ball would come to sit.

export type OpenTeam = {
	name: string;
	rank?: number;
	line?: string;
	// Its leather (and the color its name's edge is lit in).
	color: string;
	logo?: string;
	abbrev?: string;
};

export type OpenInfo = {
	// Its title, a line each.
	title: [string, string];
	// The league's own logo, printed on the game ball, if it has one.
	leagueLogo?: string;
	teams: [OpenTeam, OpenTeam];
};

const SANS = "system-ui, -apple-system, Segoe UI, Roboto, sans-serif";
const HEAVY = `"Lead In Heavy", ${SANS}`;
const BOLD = `"Lead In Bold", ${SANS}`;

// (ms, the lead-in's own time.)
const CUT = 2250;
const LAND = [2350, 2520] as const;
const FLY = 760;
// (Its own clock for what drifts - the balls turning, the beams - on at
// most this much a frame (ms): the page's thread held up a moment, they
// pause with it, never jump on.)
const DRIFT_MOST = 50;
// (Its balls in and still by this far in: its pace told apart in the log,
// moving and after - see Court3D.tsx OPEN_STILL.)
const STILL_AT = OPEN_HOLD - 100;

const clamp01 = (u: number) => Math.min(1, Math.max(0, u));
const outCubic = (u: number) => 1 - (1 - clamp01(u)) ** 3;
const inCubic = (u: number) => clamp01(u) ** 3;
const lerp = (a: number, b: number, u: number) => a + (b - a) * u;

// A team's leather: its color, kept off black and white (a ball of either
// reads as no ball at all) - and its channels, darker.
const leatherOf = (c: string): V3 => {
	const [r, g, b] = rgbOf(c);
	const l = lightness(c);
	if (l < 0.12) {
		const k = 0.12 / Math.max(0.02, l);
		return [
			Math.min(255, r * k + 18),
			Math.min(255, g * k + 18),
			Math.min(255, b * k + 20),
		];
	}
	if (l > 0.8) {
		return [r * 0.86, g * 0.86, b * 0.86];
	}
	return [r, g, b];
};
const channelOf = (l: V3): V3 => [l[0] * 0.16, l[1] * 0.16, l[2] * 0.16];

export const LeadInOpen = ({
	info,
	tRef,
	flat = false,
}: {
	info: OpenInfo;
	// The lead-in's time (ms) as of the last frame.
	tRef: RefObject<number>;
	flat?: boolean;
}) => {
	const wrapRef = useRef<HTMLDivElement | null>(null);
	const canvasRef = useRef<HTMLCanvasElement | null>(null);
	const titleRef = useRef<HTMLDivElement | null>(null);
	const sideRefs = useRef<(HTMLDivElement | null)[]>([]);
	const flatRefs = useRef<(HTMLImageElement | null)[]>([]);
	const atRef = useRef<HTMLDivElement | null>(null);
	// (Flat: each side's half of the set, and the glow on the set before it
	// splits.)
	const halfRefs = useRef<(HTMLDivElement | null)[]>([]);
	const glowRef = useRef<HTMLDivElement | null>(null);
	const infoRef = useRef(info);
	infoRef.current = info;

	useEffect(() => {
		const canvas = canvasRef.current;
		const wrap = wrapRef.current;
		if (!wrap || (!canvas && !flat)) {
			return;
		}
		let o: OpenGl | undefined;
		try {
			o = canvas && !flat ? openGlOnto(canvas) : undefined;
		} catch {
			o = undefined;
		}
		// (Flat: the set's halves cut along the seam as the picture's shape
		// has it.)
		let cutFor = "";
		let raf = 0;
		// (How it kept time, for the log: its frames, the longest between
		// two.)
		const pace = { first: 0, last: 0, n: 0, worst: 0 };
		const gaps: number[] = [];
		const moving = { n: 0, ms: 0, worst: 0 };
		let drift = performance.now();
		// (Drawn at most 60 times a second, as the game is - see pace.ts: a
		// screen of 240 drew the whole open four times as often, on the
		// card the game is made ready on under it.)
		// (Each a frame's turn on the screen after the last one's - see
		// pace.ts slotOf: one begun late drops none after it.)
		let slot = -Infinity;
		const frame = (stamp: number) => {
			raf = requestAnimationFrame(frame);
			if (stamp - slot < FRAME_GAP_MS) {
				return;
			}
			slot = slotOf(slot, stamp, 1000 / 60);
			const t = tRef.current ?? 0;
			const wall = performance.now();
			drift += pace.n > 0 ? Math.min(DRIFT_MOST, wall - pace.last) : 0;
			const now = drift;
			if (pace.n > 0) {
				pace.worst = Math.max(pace.worst, wall - pace.last);
				gaps.push(wall - pace.last);
				if (t < STILL_AT) {
					moving.n += 1;
					moving.ms += wall - pace.last;
					moving.worst = Math.max(moving.worst, wall - pace.last);
				}
			} else {
				pace.first = wall;
			}
			pace.last = wall;
			pace.n += 1;
			const W = wrap.clientWidth;
			const H = wrap.clientHeight;
			if (W <= 0 || H <= 0) {
				return;
			}
			const dpr = Math.min(2, window.devicePixelRatio || 1);
			const cw = Math.round(W * dpr);
			const ch = Math.round(H * dpr);
			if (canvas && (canvas.width !== cw || canvas.height !== ch)) {
				canvas.width = cw;
				canvas.height = ch;
			}
			const inf = infoRef.current;
			const sides = inf.teams.map((tm) => leatherOf(tm.color)) as [V3, V3];

			// THE GAME BALL, the camera pulling back off it, then away out
			// of the picture at the cut.
			const balls: OpenBall[] = [];
			const pull = outCubic(t / 2000);
			const gone = inCubic((t - (CUT - 300)) / 380);
			const bigR = H * lerp(1.25, 0.31, pull) * (1 + gone * 0.6);
			const bigY = H * 0.45;
			const floorA = 0.45 + 0.31 + 0.08;
			if (gone < 1) {
				const leagueTex = o ? logoTexture(o, inf.leagueLogo) : undefined;
				balls.push({
					x: W * lerp(0.6, 0.7, pull) + gone * W * 0.6,
					y: bigY,
					r: bigR,
					turn: turnOf(
						-0.75 + t * 0.00055 + now * 0.00012,
						0.32 - pull * 0.12,
						0.35,
					),
					leather: ballLeather() as V3,
					channel: ballChannel() as V3,
					...(leagueTex ? { logo: leagueTex } : {}),
					alpha: 1,
					floor: H * floorA,
				});
			}
			// THE TEAMS' BALLS, in from either side, turning to show their
			// logos, then easy where they sit.
			const r = Math.min(H * 0.2, W * 0.115);
			const y = H * 0.4;
			const floor = y + r + H * 0.045;
			const landed: number[] = [];
			for (const side of [0, 1] as const) {
				const u = (t - LAND[side]) / FLY;
				landed.push(clamp01(u));
				if (u <= 0) {
					continue;
				}
				const k = outCubic(u);
				const dir = side === 0 ? -1 : 1;
				const tm = inf.teams[side];
				const tex = o ? logoTexture(o, tm.logo, sides[side]) : undefined;
				const sway =
					Math.sin(now * 0.0009 + side * 2.1) * 0.13 * clamp01(u - 0.6);
				balls.push({
					x: W * (side === 0 ? 0.27 : 0.73) + dir * (1 - k) * W * 0.55,
					y,
					r,
					turn: turnOf(dir * (1 - k) * 4.2 + sway, 0.1, 0),
					leather: sides[side],
					channel: channelOf(sides[side]),
					...(tex ? { logo: tex } : {}),
					alpha: 1,
					floor,
				});
				// (A logo the card can't have: on the page over the ball,
				// flat. Flat all through: in from its side, as big as its ball.)
				const img = flatRefs.current[side];
				if (img && flat) {
					const x = W * (side === 0 ? 0.27 : 0.73) + dir * (1 - k) * W * 0.55;
					const size = r * 1.9;
					img.style.opacity = tm.logo ? "1" : "0";
					img.style.transform = `translate(${x - size / 2}px, ${y - size / 2}px) rotate(${dir * (1 - k) * 30}deg)`;
					img.style.width = `${size}px`;
					img.style.height = `${size}px`;
				} else if (img) {
					const show =
						!!tm.logo && logoRefused(o, tm.logo, sides[side]) && u > 0.85;
					img.style.opacity = show ? "1" : "0";
					if (show) {
						const x = W * (side === 0 ? 0.27 : 0.73);
						img.style.transform = `translate(${x - r * 0.55}px, ${y - r * 0.55}px)`;
						img.style.width = `${r * 1.1}px`;
						img.style.height = `${r * 1.1}px`;
					}
				}
			}
			const split = outCubic((t - (CUT - 150)) / 450);
			if (flat) {
				// The seam's slant as the card draws it (see the AT, below).
				const cut = `${W}x${H}`;
				if (cut !== cutFor) {
					cutFor = cut;
					const top = W * 0.5 - H * 0.5 * 0.22;
					const bottom = W * 0.5 + H * 0.5 * 0.22;
					const left = halfRefs.current[0];
					const right = halfRefs.current[1];
					if (left) {
						left.style.clipPath = `polygon(0 0, ${top}px 0, ${bottom}px ${H}px, 0 ${H}px)`;
					}
					if (right) {
						right.style.clipPath = `polygon(${top}px 0, ${W}px 0, ${W}px ${H}px, ${bottom}px ${H}px)`;
					}
				}
				for (const side of [0, 1] as const) {
					const half = halfRefs.current[side];
					if (half) {
						half.style.opacity = String(split);
						half.style.transform = `translateX(${(side === 0 ? -1 : 1) * (1 - split) * 6}%)`;
					}
				}
				const glow = glowRef.current;
				if (glow) {
					glow.style.opacity = String(1 - split);
					glow.style.transform = `translateX(${(t / CUT) * 18 - 9}%)`;
				}
			}
			if (o && !o.lost) {
				openDraw(
					o,
					cw,
					ch,
					dpr,
					{
						sides,
						split,
						seam: 0.5,
						floor: t < CUT ? floorA : floor / H,
						t: now,
					},
					balls,
				);
			}

			// The words: the title by the game ball, cut off with it; each
			// team's name under its ball as it lands; AT between them.
			const title = titleRef.current;
			if (title) {
				const inU = outCubic((t - 450) / 520);
				const out = clamp01((t - (CUT - 260)) / 220);
				title.style.clipPath = `inset(0 ${(1 - inU) * 100}% 0 0)`;
				title.style.transform = `translateX(${(1 - inU) * -3 + out * -6}cqw)`;
				title.style.opacity = String(1 - out);
			}
			for (const side of [0, 1] as const) {
				const el = sideRefs.current[side];
				if (el) {
					const u = clamp01((landed[side]! - 0.55) / 0.45);
					el.style.opacity = String(u);
					el.style.transform = `translateY(${(1 - outCubic(u)) * 1.2}em)`;
					el.style.top = `${floor + H * 0.025}px`;
				}
			}
			const at = atRef.current;
			if (at) {
				const u = clamp01((t - 2950) / 300);
				at.style.opacity = String(u);
				at.style.top = `${y}px`;
				// (On the seam, where it is at that height.)
				at.style.left = `${W * 0.5 + (y - H * 0.5) * 0.22}px`;
			}
		};
		raf = requestAnimationFrame(frame);
		return () => {
			cancelAnimationFrame(raf);
			if (pace.n > 1) {
				const s = (pace.last - pace.first) / 1000;
				// (The soonest tenth of its frames as late as the typical one:
				// the screen held to that, not the page - see screenBeat.ts.)
				gaps.sort((a, b) => a - b);
				const gapAt = (q: number) =>
					Math.round(gaps[Math.floor((gaps.length - 1) * q)]!);
				logLine(
					`lead-in open: ${Math.round((pace.n - 1) / s)} fps over ${s.toFixed(1)} s, longest frame ${Math.round(pace.worst)} ms, typically ${gapAt(0.5)} ms, a tenth of them ${gapAt(0.1)} or less${moving.n > 0 ? ` (its balls coming in: ${Math.round((moving.n * 1000) / moving.ms)} fps over ${(moving.ms / 1000).toFixed(1)} s, longest frame ${Math.round(moving.worst)} ms)` : ""}`,
				);
			}
			if (o) {
				openDrop(o);
			}
		};
	}, [tRef, flat]);

	return (
		<div
			ref={wrapRef}
			style={{
				position: "absolute",
				inset: 0,
				overflow: "hidden",
				background: "#030405",
				fontSize: "clamp(7px, 1.55cqw, 17px)",
				containerType: "size",
			}}
		>
			{flat ? (
				<>
					<div
						ref={glowRef}
						style={{
							position: "absolute",
							inset: "-10% -20%",
							background:
								"radial-gradient(ellipse 45% 60% at 60% 45%, rgba(120,140,170,0.35), rgba(20,26,36,0.2) 55%, transparent 75%)",
						}}
					/>
					{info.teams.map((tm, side) => {
						const [r, g, b] = leatherOf(tm.color);
						const lit = `rgb(${r}, ${g}, ${b})`;
						const dark = `rgb(${r * 0.35}, ${g * 0.35}, ${b * 0.35})`;
						return (
							<div
								key={`half${side}`}
								ref={(el) => {
									halfRefs.current[side] = el;
								}}
								style={{
									position: "absolute",
									inset: 0,
									opacity: 0,
									background: `radial-gradient(ellipse 60% 75% at ${side === 0 ? 27 : 73}% 40%, ${lit}, ${dark} 80%)`,
								}}
							/>
						);
					})}
				</>
			) : (
				<canvas
					ref={canvasRef}
					style={{
						position: "absolute",
						inset: 0,
						width: "100%",
						height: "100%",
					}}
				/>
			)}
			<div
				ref={titleRef}
				style={{
					position: "absolute",
					left: "7cqw",
					top: "50%",
					transform: "translateY(-50%)",
					marginTop: "-9cqh",
					fontFamily: HEAVY,
					color: "#f4f6f8",
					textTransform: "uppercase",
					lineHeight: 0.86,
					letterSpacing: "0.01em",
					textShadow: "0 0.04em 0.3em rgba(0,0,0,0.6)",
					clipPath: "inset(0 100% 0 0)",
				}}
			>
				<div style={{ fontSize: "9.5cqh", color: "#aab3bf" }}>
					{info.title[0]}
				</div>
				<div style={{ fontSize: "17cqh" }}>{info.title[1]}</div>
			</div>
			{info.teams.map((tm, side) => (
				<img
					key={`flat${side}`}
					ref={(el) => {
						flatRefs.current[side] = el;
					}}
					src={tm.logo}
					alt=""
					style={{
						position: "absolute",
						left: 0,
						top: 0,
						objectFit: "contain",
						opacity: 0,
						display: tm.logo ? undefined : "none",
					}}
				/>
			))}
			{info.teams.map((tm, side) => (
				<div
					key={side}
					ref={(el) => {
						sideRefs.current[side] = el;
					}}
					style={{
						position: "absolute",
						left: side === 0 ? "2cqw" : "52cqw",
						width: "46cqw",
						textAlign: "center",
						color: "#f4f6f8",
						opacity: 0,
						textShadow: "0 0.05em 0.4em rgba(0,0,0,0.7)",
					}}
				>
					<div
						style={{
							fontFamily: HEAVY,
							fontSize: "9cqh",
							lineHeight: 0.95,
							textTransform: "uppercase",
							whiteSpace: "nowrap",
							overflow: "hidden",
							textOverflow: "ellipsis",
						}}
					>
						{tm.rank !== undefined ? (
							<span
								style={{
									fontSize: "0.5em",
									verticalAlign: "0.62em",
									marginRight: "0.3em",
									color: "#c9d1db",
								}}
							>
								{tm.rank}
							</span>
						) : null}
						{tm.name}
					</div>
					{tm.line ? (
						<div
							style={{
								fontFamily: BOLD,
								fontSize: "4.4cqh",
								marginTop: "0.5cqh",
								color: "#c9d1db",
								letterSpacing: "0.04em",
								textTransform: "uppercase",
								fontVariantNumeric: "tabular-nums",
							}}
						>
							{tm.line}
						</div>
					) : null}
				</div>
			))}
			<div
				ref={atRef}
				style={{
					position: "absolute",
					transform: "translate(-50%, -50%)",
					padding: "0.15em 0.35em",
					background: "#05070a",
					fontFamily: HEAVY,
					fontSize: "6cqh",
					color: "#f4f6f8",
					opacity: 0,
					letterSpacing: "0.06em",
				}}
			>
				AT
			</div>
		</div>
	);
};
