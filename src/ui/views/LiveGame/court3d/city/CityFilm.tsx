import { useEffect, useRef, useState } from "react";
import type { CityFilmOf } from "../../../../../common/cityFilm.ts";
import { hash01 } from "../../../../../common/tipTimes.ts";
import type { ScoreBugStyle } from "../../../../../common/types.ts";
import { addFonts, family } from "../CustomScoreBug.tsx";
import { rgbOf } from "../figure.ts";
import { coarseHere } from "../here.ts";
import { askFonts } from "../LeadIn.tsx";
import { BUILT_IN_SKIN, cardFontsOf, cardSkinOf } from "../LeadInCard.tsx";
import { leadInBarsOf } from "../leadInInfo.ts";
import { SLACK_MS, slotOf } from "../pace.ts";
import { logLine } from "../runLog.ts";
import { readCity } from "./cityFile.ts";
import { type CityDetail, type CityGl, cityOnto } from "./cityGl.ts";
import { leavesOf, snowFromOf, sunAt, weatherOf } from "./citySky.ts";

// THE CITY THE GAME IS IN, FROM THE AIR: what a broadcast comes on with,
// before its open - the skyline, the bridge, the river, at the hour the game
// tips there and in a night's weather for the month. Drawn off its own file
// (cityFile.ts) on a graphics card of its own, all of it let go of as it
// ends: before anything of the court is drawn (see courtGame.ts `covered`),
// and on a phone before the court is on the page at all (see Court3D.tsx).
// Not here in a few seconds, or gone wrong: straight to the open.

// (ms) How long its file and its first picture may take, and its coming up
// out of black and going down into it.
const WAIT_MOST = 5000;
const FADE_IN = 700;
const FADE_OUT = 350;

// What a device is given: a phone, a smaller picture at half the rate (the
// game being built beside it), its shadows and ground coarser, nothing
// mirrored in its water.
const PHONE: CityDetail = {
	most: 960,
	samples: 2,
	shadow: 1024,
	pic: 1024,
	mirror: false,
};
const COMPUTER: CityDetail = {
	most: 1600,
	samples: 4,
	shadow: 2048,
	pic: 2048,
	mirror: true,
};
// (Smaller again when frames come this much later than they are asked for,
// over this many - at least so big.)
const LATE = 1.45;
const LATE_OVER = 24;
const MOST_LEAST = 560;

const smooth = (u: number) => {
	const c = Math.min(1, Math.max(0, u));
	return c * c * (3 - 2 * c);
};

const pictureOf = (part: Uint8Array, size?: number) =>
	createImageBitmap(new Blob([new Uint8Array(part)], { type: "image/webp" }), {
		premultiplyAlpha: "none",
		colorSpaceConversion: "none",
		...(size === undefined
			? {}
			: { resizeWidth: size, resizeHeight: size, resizeQuality: "high" }),
	});

const load = async (
	film: CityFilmOf,
	canvas: HTMLCanvasElement,
	how: CityDetail,
	signal: AbortSignal,
) => {
	const r = await fetch(`/img/cities/${film.key}.bin?v=${film.v}`, { signal });
	if (!r.ok || !r.body) {
		throw new Error(`city ${film.key}: ${r.status}`);
	}
	const city = readCity(
		await new Response(
			r.body.pipeThrough(new DecompressionStream("gzip")),
		).arrayBuffer(),
	);
	const pics = await Promise.all([
		pictureOf(city.part("nearPic"), how.pic),
		pictureOf(city.part("farPic")),
		pictureOf(city.part("farShape")),
	]);
	try {
		if (signal.aborted) {
			return undefined;
		}
		const [near, far, shape] = pics;
		const gl = cityOnto(canvas, city, { near, far, shape }, how);
		return gl ? { gl, head: city.head } : undefined;
	} finally {
		// (On the card: the page's copies let go of.)
		for (const pic of pics) {
			pic.close();
		}
	}
};

export const CityFilm = ({
	boxScore,
	scoreBug,
	onOver,
}: {
	boxScore: any;
	// The broadcast picked to watch it on (see Court3D's Props).
	scoreBug?: ScoreBugStyle | null;
	onOver: () => void;
}) => {
	const film: CityFilmOf = boxScore.cityFilm;
	const wrapRef = useRef<HTMLDivElement | null>(null);
	const canvasRef = useRef<HTMLCanvasElement | null>(null);
	const onOverRef = useRef(onOver);
	onOverRef.current = onOver;
	const [place, setPlace] = useState<string | undefined>(undefined);
	const [going, setGoing] = useState(false);
	const homeColor: string = boxScore.teams?.[0]?.colors?.[0] ?? "#2a3a52";

	useEffect(() => {
		const canvas = canvasRef.current;
		const wrap = wrapRef.current;
		if (!canvas || !wrap) {
			return;
		}
		const phone = coarseHere();
		const how = { ...(phone ? PHONE : COMPUTER) };
		const gap = 1000 / (phone ? 30 : 60);
		const ac = new AbortController();
		let gl: CityGl | undefined;
		let raf = 0;
		let over = false;
		const end = (why?: string) => {
			if (over) {
				return;
			}
			over = true;
			cancelAnimationFrame(raf);
			if (why) {
				logLine(`the city left out: ${why}`);
			}
			onOverRef.current();
		};
		const timer = setTimeout(() => {
			if (!gl) {
				end(`not here in ${WAIT_MOST / 1000} s`);
			}
		}, WAIT_MOST);
		// (Nobody looking: on with the game.)
		const hidden = () => {
			if (document.hidden) {
				end("the page out of sight");
			}
		};
		document.addEventListener("visibilitychange", hidden);
		hidden();
		const began = performance.now();
		load(film, canvas, how, ac.signal)
			.then((got) => {
				if (ac.signal.aborted || over || !got) {
					got?.gl.drop();
					if (!ac.signal.aborted) {
						end("no graphics card for it");
					}
					return;
				}
				gl = got.gl;
				const { head } = got;
				const draw = (k: number) => hash01("city", film.key, film.at, k);
				const month = head.climate[new Date(film.at).getUTCMonth()]!;
				const look = {
					sunDir: sunAt(film.at, head.lat, head.lon),
					weather: weatherOf(month, head.sky.fog ?? 0, draw),
					leaves: leavesOf(month[0]),
					snowFrom: snowFromOf(month[0], head.base),
					team: rgbOf(homeColor).map((v) => (v / 255) ** 2.2) as [
						number,
						number,
						number,
					],
					seed: draw(0),
				};
				let t = 0;
				let last: number | undefined;
				let slot = -Infinity;
				const paced = { n: 0, ms: 0, all: 0, frames: 0, worst: 0 };
				let leaving = false;
				const frame = (stamp: number) => {
					raf = requestAnimationFrame(frame);
					if (stamp - slot < gap - SLACK_MS) {
						return;
					}
					slot = slotOf(slot, stamp, gap);
					const now = performance.now();
					if (last === undefined) {
						logLine(
							`the city (${film.key}) up in ${((now - began) / 1000).toFixed(1)} s, ${Math.round(got.gl.bytes / 1e6)} MB on its card`,
						);
						setPlace(head.name);
					} else {
						// (The page's thread held up a moment: it pauses with it. A
						// device slow all through still sees it out on time, or near.)
						const dt = now - last;
						t += Math.min(300, dt);
						paced.n += 1;
						paced.ms += dt;
						paced.all += dt;
						paced.frames += 1;
						paced.worst = Math.max(paced.worst, dt);
						if (paced.n >= LATE_OVER) {
							if (paced.ms / paced.n > gap * LATE && how.most > MOST_LEAST) {
								how.most = Math.max(
									MOST_LEAST,
									Math.round(Math.min(how.most, canvas.width) * 0.75),
								);
							}
							paced.n = 0;
							paced.ms = 0;
						}
					}
					last = now;
					const left = got.gl.ms - t;
					if (left < FADE_OUT + 250 && !leaving) {
						leaving = true;
						setGoing(true);
					}
					if (got.gl.lost()) {
						end("its graphics card lost");
						return;
					}
					if (left <= 0) {
						logLine(
							`the city: ${paced.frames} frames, ${(paced.all / Math.max(1, paced.frames)).toFixed(0)} ms apart, the longest ${paced.worst.toFixed(0)}, ${canvas.width} px across`,
						);
						end();
						return;
					}
					const dpr = Math.min(2, window.devicePixelRatio || 1);
					got.gl.draw(
						t,
						Math.round(wrap.clientWidth * dpr),
						Math.round(wrap.clientHeight * dpr),
						{ ...look, fade: smooth(t / FADE_IN) * smooth(left / FADE_OUT) },
					);
				};
				raf = requestAnimationFrame(frame);
			})
			.catch((error: unknown) => {
				if (!ac.signal.aborted) {
					end(String(error));
				}
			});
		return () => {
			over = true;
			ac.abort();
			clearTimeout(timer);
			cancelAnimationFrame(raf);
			document.removeEventListener("visibilitychange", hidden);
			gl?.drop();
		};
		// eslint-disable-next-line react-hooks/exhaustive-deps
	}, [film.key, film.at]);

	// WHERE IT IS, in its broadcast's look (see LeadInCard.tsx).
	askFonts();
	const bars = leadInBarsOf(boxScore, scoreBug);
	const own = cardSkinOf(bars);
	const skin = { ...BUILT_IN_SKIN, ...own };
	const fonts = cardFontsOf(own, bars);
	const fontKey = fonts.map((f) => f.name).join("|");
	useEffect(() => {
		void addFonts(fonts);
		// eslint-disable-next-line react-hooks/exhaustive-deps
	}, [fontKey]);
	const site = boxScore.leadIn?.site;
	const town: string | undefined = site?.city ?? place;

	return (
		<div
			ref={wrapRef}
			style={{
				position: "absolute",
				inset: 0,
				zIndex: 1,
				overflow: "hidden",
				background: "#000",
			}}
		>
			<canvas
				ref={canvasRef}
				style={{
					position: "absolute",
					inset: 0,
					width: "100%",
					height: "100%",
				}}
			/>
			{place && town ? (
				<div
					style={{
						position: "absolute",
						left: "4cqw",
						bottom: "5cqw",
						fontSize: "clamp(9px, 1.55cqw, 26px)",
						padding: "0.45em 1em 0.5em",
						background: skin.background,
						borderLeft: `0.3em solid ${homeColor}`,
						borderRadius: skin.radius,
						boxShadow: skin.shadow,
						textTransform: skin.upper ? "uppercase" : undefined,
						fontStyle: skin.italic ? "italic" : undefined,
						whiteSpace: "nowrap",
						opacity: going ? 0 : 1,
						transform: going ? "translateX(-1em)" : undefined,
						transition: "opacity 0.3s ease-in, transform 0.3s ease-in",
						animation: "court3dCityPlace 0.6s 0.5s ease-out both",
					}}
				>
					<style>
						{`@keyframes court3dCityPlace { from { opacity: 0; clip-path: inset(0 100% 0 0); } to { clip-path: inset(0 0 0 0); } }`}
					</style>
					<div
						style={{
							fontFamily: family(skin.font),
							fontSize: `${2.3 * skin.fontScale}em`,
							lineHeight: 1.05,
							letterSpacing: "0.02em",
							color: skin.ink,
						}}
					>
						{town}
						{site?.state ? `, ${site.state}` : ""}
					</div>
					{site?.arena ? (
						<div
							style={{
								fontFamily: family(skin.bodyFont),
								fontSize: "1.2em",
								letterSpacing: "0.04em",
								color: skin.dim,
							}}
						>
							{site.arena}
						</div>
					) : null}
				</div>
			) : null}
			{/* (Whose map it is drawn off: its license's one condition.) */}
			<span
				style={{
					position: "absolute",
					right: "1cqw",
					top: "0.8cqw",
					fontSize: "clamp(7px, 0.8cqw, 11px)",
					color: "rgba(255,255,255,0.55)",
					textShadow: "0 1px 2px rgba(0,0,0,0.6)",
				}}
			>
				Map data © OpenStreetMap contributors, Overture Maps
			</span>
			<button
				type="button"
				onClick={() => {
					onOverRef.current();
				}}
				style={{
					position: "absolute",
					right: "2cqw",
					bottom: "2cqw",
					zIndex: 2,
					padding: "0.4em 0.9em",
					fontFamily: "system-ui, -apple-system, Segoe UI, Roboto, sans-serif",
					fontWeight: 700,
					fontSize: "clamp(11px, 1.6cqw, 14px)",
					color: "#fff",
					background: "rgba(10, 10, 14, 0.7)",
					border: "1px solid rgba(255, 255, 255, 0.35)",
					borderRadius: 999,
					cursor: "pointer",
				}}
			>
				Skip ›
			</button>
		</div>
	);
};
