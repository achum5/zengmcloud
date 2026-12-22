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
	openReady,
	turnOf,
	type V3,
} from "./leadInBall.ts";
import { type Front, OPEN_MS, SHUT_ACROSS, TITLE_MS } from "./leadInFront.ts";
import { logLine } from "./runLog.ts";

// THE LEAD-IN'S TITLE AND THE TEAMS' DOORS (see leadInFront.ts, whose turns
// they are): the game ball in past the lens, all over the picture, and back
// off it, the broadcast's title by it; then the two teams' doors in from
// either side to shut across the picture, each team's ball in with its own,
// turning, its logo printed on it, to sit over the glossy floor with its name
// under it. Drawn on a graphics card of its own (leadInBall.ts): the real
// ball, not a drawing of one.
// Once they are shut and still, each is a picture on the page (the card let
// go of): what holds the page's thread up from then on - the court made ready
// behind them - doesn't hold them, easing in on their own till they part.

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

// (ms) The game ball in past the lens, then back off it; and away as the
// doors come, from this long before they do.
const BALL_IN = 320;
const BALL_BACK = 1500;
const BALL_AWAY = 330;
// Each team's ball in with its door, from so far into their shutting.
const LAND = [90, 230] as const;
const FLY = 760;
// How far each door is off, open: a share of the picture's width.
const DOOR_OFF = 0.62;
// (They meet, as near as can be seen.)
const SHUT_MET = SHUT_ACROSS * 0.88;
// The seam's slant: across, for each pixel down.
const SLANT = 0.22;
// (Waited on for the logos this long before the doors are made pictures.)
const LOGOS_MOST = 1500;
// (Its own clock for what drifts - the balls turning, the beams - on at most
// this much a frame (ms): the page's thread held up a moment, they pause
// with it, never jump on.)
const DRIFT_MOST = 50;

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

// Where all of it goes in a picture W by H.
const layOf = (W: number, H: number) => {
	const r = Math.min(H * 0.2, W * 0.115);
	const y = H * 0.4;
	const floor = y + r + H * 0.045;
	return {
		r,
		y,
		floor,
		x: [W * 0.27, W * 0.73] as const,
		names: floor + H * 0.025,
		// (The seam, along the top, the bottom, and where the balls are.)
		top: W * 0.5 - H * 0.5 * SLANT,
		foot: W * 0.5 + H * 0.5 * SLANT,
		seam: W * 0.5 + (y - H * 0.5) * SLANT,
	};
};

export const LeadInDoors = ({
	info,
	paintRef,
}: {
	info: OpenInfo;
	// Told where the lead-in has got to, each frame - with the dark set of
	// its own behind the title, or the city there (`dark`).
	paintRef: RefObject<((f: Front, dark: boolean) => void) | undefined>;
}) => {
	const wrapRef = useRef<HTMLDivElement | null>(null);
	const canvasRef = useRef<HTMLCanvasElement | null>(null);
	const titleRef = useRef<HTMLDivElement | null>(null);
	const bothRef = useRef<HTMLDivElement | null>(null);
	const doorRefs = useRef<(HTMLDivElement | null)[]>([]);
	const picRefs = useRef<(HTMLCanvasElement | null)[]>([]);
	const nameRefs = useRef<(HTMLDivElement | null)[]>([]);
	const flatRefs = useRef<(HTMLImageElement | null)[]>([]);
	const atRef = useRef<HTMLDivElement | null>(null);
	const infoRef = useRef(info);
	infoRef.current = info;

	useEffect(() => {
		const canvas = canvasRef.current;
		const wrap = wrapRef.current;
		if (!canvas || !wrap) {
			return;
		}
		let o: OpenGl | undefined;
		try {
			o = openGlOnto(canvas);
		} catch {
			o = undefined;
		}
		if (!o) {
			logLine("lead-in: no graphics card for its title and doors");
		}
		let drift = performance.now();
		let last = drift;
		// Ms since the title came on, since its ball began to leave.
		let titled: number | undefined;
		let leaving: number | undefined;
		let was: Front["turn"] | undefined;
		let warmed = false;
		// The doors: a picture each by now, opening.
		let still = false;
		let shutAt: number | undefined;
		let opening = false;

		const logosOf = (inf: OpenInfo, sides: readonly V3[]) =>
			[
				[inf.leagueLogo, undefined],
				[inf.teams[0].logo, sides[0]],
				[inf.teams[1].logo, sides[1]],
			] as const;

		// A frame of it on the card: `shut`, how far into the doors' shutting
		// (ms; undefined, not yet), over the dark set or not.
		const draw = (
			W: number,
			H: number,
			shut: number | undefined,
			dark: number,
		) => {
			const dpr = Math.min(2, window.devicePixelRatio || 1);
			const cw = Math.round(W * dpr);
			const ch = Math.round(H * dpr);
			if (canvas.width !== cw || canvas.height !== ch) {
				canvas.width = cw;
				canvas.height = ch;
			}
			if (!o || o.lost) {
				return;
			}
			const inf = infoRef.current;
			const sides = inf.teams.map((tm) => leatherOf(tm.color)) as [V3, V3];
			const lay = layOf(W, H);
			const balls: OpenBall[] = [];
			// THE GAME BALL: in from the right all over the picture, back off
			// the lens, then away past it.
			const gone =
				leaving === undefined ? 0 : inCubic(leaving / (BALL_AWAY + 50));
			if (titled !== undefined && gone < 1) {
				const came = outCubic(titled / BALL_IN);
				const back = outCubic((titled - BALL_IN * 0.75) / BALL_BACK);
				const leagueTex = logoTexture(o, inf.leagueLogo);
				balls.push({
					x:
						W * lerp(0.6, 0.7, back) +
						(1 - came) * (W * 0.4 + H * 1.3) +
						gone * W * 0.6,
					y: H * 0.45,
					r: H * lerp(1.3, 0.31, back) * (1 + gone * 0.6),
					turn: turnOf(
						-0.75 - (1 - came) * 0.9 + titled * 0.00055 + drift * 0.00012,
						0.32 - back * 0.12,
						0.35,
					),
					leather: ballLeather() as V3,
					channel: ballChannel() as V3,
					...(leagueTex ? { logo: leagueTex } : {}),
					alpha: 1,
					...(dark > 0 ? { floor: H * 0.84 } : {}),
				});
			}
			// THE TEAMS' BALLS, in with their doors, turning to show their
			// logos, then easy where they sit.
			if (shut !== undefined) {
				for (const side of [0, 1] as const) {
					const u = (shut - LAND[side]) / FLY;
					if (u <= 0) {
						continue;
					}
					const k = outCubic(u);
					const dir = side === 0 ? -1 : 1;
					const tex = logoTexture(o, inf.teams[side].logo, sides[side]);
					const sway =
						Math.sin(drift * 0.0009 + side * 2.1) * 0.13 * clamp01(u - 0.6);
					balls.push({
						x: lay.x[side] + dir * (1 - k) * W * 0.55,
						y: lay.y,
						r: lay.r,
						turn: turnOf(dir * (1 - k) * 4.2 + sway, 0.1, 0),
						leather: sides[side],
						channel: channelOf(sides[side]),
						...(tex ? { logo: tex } : {}),
						alpha: 1,
						floor: lay.floor,
					});
				}
			}
			const across = shut === undefined ? 0 : outCubic(shut / SHUT_ACROSS);
			openDraw(
				o,
				cw,
				ch,
				dpr,
				{
					sides,
					gap: (1 - across) * DOOR_OFF * W + (across >= 1 ? 0 : 2),
					hit:
						shut === undefined || shut < SHUT_MET
							? 0
							: Math.exp(-(shut - SHUT_MET) / 160),
					dark,
					shade:
						titled === undefined
							? 0
							: 0.62 * outCubic((titled - 200) / 400) * (1 - gone),
					floor: shut === undefined ? 0.84 : lay.floor / H,
					t: drift,
				},
				balls,
			);
		};

		// THE DOORS EACH A PICTURE ON THE PAGE, as they stand: off the card -
		// or, with no card for them, painted here, each side's color with its
		// logo on it.
		const settle = (W: number, H: number) => {
			still = true;
			const lay = layOf(W, H);
			const onCard = !!o && !o.lost;
			if (onCard) {
				draw(W, H, Infinity, 0);
			}
			const k = canvas.width / W;
			for (const side of [0, 1] as const) {
				const pic = picRefs.current[side];
				const g = pic?.getContext("2d");
				if (!pic || !g) {
					continue;
				}
				// (Only as much of the picture as its door takes up. The home's a
				// hair under the road's, along the seam.)
				const x0 = side === 0 ? 0 : Math.floor(lay.top) - 2;
				const x1 = side === 0 ? Math.ceil(lay.foot) + 1 : W;
				pic.width = Math.round((x1 - x0) * k);
				pic.height = Math.round(H * k);
				pic.style.left = `${(x0 / W) * 100}%`;
				pic.style.width = `${((x1 - x0) / W) * 100}%`;
				g.setTransform(k, 0, 0, k, -x0 * k, 0);
				g.beginPath();
				if (side === 0) {
					g.moveTo(-2, -2);
					g.lineTo(lay.top - SLANT * 2, -2);
					g.lineTo(lay.foot + SLANT * 2, H + 2);
					g.lineTo(-2, H + 2);
				} else {
					g.moveTo(lay.top - 1.5 - SLANT * 2, -2);
					g.lineTo(W + 2, -2);
					g.lineTo(W + 2, H + 2);
					g.lineTo(lay.foot - 1.5 + SLANT * 2, H + 2);
				}
				g.closePath();
				g.clip();
				if (onCard) {
					g.drawImage(canvas, 0, 0, W, H);
				} else {
					const [r, gr, b] = leatherOf(infoRef.current.teams[side].color);
					const light = g.createRadialGradient(
						lay.x[side],
						lay.y,
						0,
						lay.x[side],
						lay.y,
						W * 0.6,
					);
					light.addColorStop(0, `rgb(${r * 0.75}, ${gr * 0.75}, ${b * 0.75})`);
					light.addColorStop(1, `rgb(${r * 0.2}, ${gr * 0.2}, ${b * 0.2})`);
					g.fillStyle = light;
					g.fillRect(-2, -2, W + 4, H + 4);
				}
				// A logo the card can't have: on the page over its ball.
				const img = flatRefs.current[side];
				const tm = infoRef.current.teams[side];
				if (img) {
					const refused =
						!!tm.logo &&
						(!onCard || logoRefused(o, tm.logo, leatherOf(tm.color)));
					const size = lay.r * (onCard ? 1.1 : 1.9);
					img.style.opacity = refused ? "1" : "0";
					img.style.left = `${lay.x[side] - size / 2}px`;
					img.style.top = `${lay.y - size / 2}px`;
					img.style.width = `${size}px`;
					img.style.height = `${size}px`;
				}
			}
			canvas.style.display = "none";
			if (o) {
				openDrop(o);
				o = undefined;
			}
			canvas.width = 1;
			canvas.height = 1;
			// (Easing in on them, on the page's compositor: on whatever its
			// thread is at.)
			bothRef.current?.animate?.(
				[{ transform: "scale(1)" }, { transform: "scale(1.07)" }],
				{ duration: 20_000, easing: "linear", fill: "forwards" },
			);
		};
		// (With no card for it, the doors come across as pictures.)
		const across = (off: number, ms: number, easing: string, shut: boolean) => {
			for (const side of [0, 1] as const) {
				const away = `translateX(${(side === 0 ? -1 : 1) * off * 100}%)`;
				doorRefs.current[side]?.animate?.(
					shut
						? [{ transform: away }, { transform: "none" }]
						: [{ transform: "none" }, { transform: away }],
					{ duration: ms, easing, fill: "both" },
				);
			}
		};

		const words = (W: number, H: number, landed: number) => {
			const lay = layOf(W, H);
			for (const side of [0, 1] as const) {
				const el = nameRefs.current[side];
				if (el) {
					const u = clamp01(((landed - LAND[side]) / FLY - 0.55) / 0.45);
					el.style.opacity = String(u);
					el.style.transform = `translateY(${(1 - outCubic(u)) * 1.2}em)`;
					el.style.top = `${lay.names}px`;
				}
			}
			const at = atRef.current;
			if (at) {
				at.style.opacity = String(clamp01((landed - 850) / 250));
				at.style.top = `${lay.y}px`;
				at.style.left = `${lay.seam}px`;
			}
		};

		paintRef.current = (f, dark) => {
			const now = performance.now();
			const dt = Math.min(DRIFT_MOST, now - last);
			last = now;
			drift += dt;
			const W = wrap.clientWidth;
			const H = wrap.clientHeight;
			if (W <= 0 || H <= 0) {
				return;
			}
			const inf = infoRef.current;
			const from = was;
			was = f.turn;
			if (f.turn === "title") {
				titled = f.at;
				leaving =
					f.at > TITLE_MS - BALL_AWAY ? f.at - TITLE_MS + BALL_AWAY : undefined;
			} else if (f.turn === "shut" && titled !== undefined) {
				// (The title cut short: its ball away from here.)
				if (from === "title") {
					leaving ??= 0;
				}
				titled += dt;
				leaving = (leaving ?? BALL_AWAY * 2) + dt;
			}
			const title = titleRef.current;
			if (title) {
				const on = titled !== undefined && (leaving ?? 0) < BALL_AWAY;
				title.style.visibility = on ? "visible" : "hidden";
				if (on) {
					const inU = outCubic((titled! - 480) / 480);
					const out = clamp01((leaving ?? 0) / (BALL_AWAY - 80));
					title.style.clipPath = `inset(-10% ${(1 - inU) * 100}% -10% 0)`;
					title.style.transform = `translate(${(1 - inU) * -3 + out * -6}cqw, -50%)`;
					title.style.opacity = String(1 - out);
				}
			}
			switch (f.turn) {
				case "title":
					canvas.style.visibility = "visible";
					draw(W, H, undefined, dark ? 1 : 0);
					return;
				case "shut":
					if (o && !o.lost) {
						canvas.style.visibility = "visible";
						draw(W, H, f.at, dark ? 1 : 0);
					} else if (!still) {
						settle(W, H);
						across(
							DOOR_OFF,
							SHUT_ACROSS,
							"cubic-bezier(0.2, 0.7, 0.3, 1)",
							true,
						);
					}
					words(W, H, f.at);
					return;
				case "hold":
				case "card":
					if (!f.doors) {
						break;
					}
					if (!still) {
						shutAt ??= now;
						words(W, H, Infinity);
						const sides = inf.teams.map((tm) => leatherOf(tm.color));
						if (
							!o ||
							o.lost ||
							openReady(o, logosOf(inf, sides).slice(1)) ||
							now - shutAt > LOGOS_MOST
						) {
							settle(W, H);
						} else {
							canvas.style.visibility = "visible";
							draw(W, H, Infinity, 0);
						}
					}
					return;
				case "open":
					if (!still) {
						words(W, H, Infinity);
						settle(W, H);
					}
					if (!opening) {
						opening = true;
						across(DOOR_OFF, OPEN_MS, "cubic-bezier(0.55, 0, 0.25, 1)", false);
						atRef.current?.animate?.([{ opacity: 1 }, { opacity: 0 }], {
							duration: 140,
							fill: "forwards",
						});
					}
					return;
				default:
					break;
			}
			// (Not its turn: its pictures had on the card meanwhile, before
			// anything of it is seen.)
			titled = undefined;
			leaving = undefined;
			canvas.style.visibility = "hidden";
			if (o && !o.lost && !warmed) {
				const sides = inf.teams.map((tm) => leatherOf(tm.color));
				warmed = openReady(o, logosOf(inf, sides));
			}
		};
		if (o) {
			// (Its programs made ready with a first frame, before anything of the
			// lead-in moves.)
			const W = Math.max(2, wrap.clientWidth);
			const H = Math.max(2, wrap.clientHeight);
			titled = BALL_IN + BALL_BACK;
			draw(W, H, 300, 0);
			titled = undefined;
		}
		return () => {
			paintRef.current = undefined;
			if (o) {
				openDrop(o);
			}
		};
	}, [paintRef]);

	return (
		<div
			ref={wrapRef}
			style={{
				position: "absolute",
				inset: 0,
				overflow: "hidden",
				containerType: "size",
			}}
		>
			<canvas
				ref={canvasRef}
				style={{
					position: "absolute",
					inset: 0,
					width: "100%",
					height: "100%",
					visibility: "hidden",
				}}
			/>
			<div
				ref={titleRef}
				style={{
					position: "absolute",
					left: "7cqw",
					top: "41%",
					transform: "translateY(-50%)",
					fontFamily: HEAVY,
					color: "#f4f6f8",
					textTransform: "uppercase",
					lineHeight: 0.86,
					letterSpacing: "0.01em",
					textShadow: "0 0.04em 0.3em rgba(0,0,0,0.6)",
					visibility: "hidden",
				}}
			>
				<div style={{ fontSize: "9.5cqh", color: "#c3cad3" }}>
					{info.title[0]}
				</div>
				<div style={{ fontSize: "17cqh" }}>{info.title[1]}</div>
			</div>
			<div
				ref={bothRef}
				style={{
					position: "absolute",
					inset: 0,
					transformOrigin: "50% 40%",
				}}
			>
				{/* (The home's first, the road's over it along the seam.) */}
				{([1, 0] as const).map((side) => {
					const tm = info.teams[side];
					return (
						<div
							key={side}
							ref={(el) => {
								doorRefs.current[side] = el;
							}}
							style={{ position: "absolute", inset: 0, color: "#f4f6f8" }}
						>
							<canvas
								ref={(el) => {
									picRefs.current[side] = el;
								}}
								width={1}
								height={1}
								style={{ position: "absolute", top: 0, height: "100%" }}
							/>
							<img
								ref={(el) => {
									flatRefs.current[side] = el;
								}}
								src={tm.logo}
								alt=""
								style={{
									position: "absolute",
									objectFit: "contain",
									opacity: 0,
									display: tm.logo ? undefined : "none",
								}}
							/>
							<div
								ref={(el) => {
									nameRefs.current[side] = el;
								}}
								style={{
									position: "absolute",
									left: side === 0 ? "2cqw" : "52cqw",
									width: "46cqw",
									textAlign: "center",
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
							{side === 0 ? (
								<div
									ref={atRef}
									style={{
										position: "absolute",
										transform: "translate(-50%, -50%)",
										padding: "0.15em 0.35em",
										background: "#05070a",
										fontFamily: HEAVY,
										fontSize: "6cqh",
										opacity: 0,
										letterSpacing: "0.06em",
									}}
								>
									AT
								</div>
							) : null}
						</div>
					);
				})}
			</div>
		</div>
	);
};
