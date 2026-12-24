import {
	createContext,
	useCallback,
	useContext,
	useEffect,
	useRef,
	useState,
	type CSSProperties,
	type ReactNode,
} from "react";
import { createPortal } from "react-dom";
import { useLocal } from "../util/local.ts";
import { usePlayerFace } from "../util/playerFaces.ts";
import { PicLogo, Picture, teamVars } from "./LeagueHub/FrontPage.tsx";

// A STORY: slides tapped through one at a time over the page, like a phone's
// stories - the bars across the top, a tap on the left third back, anywhere
// else on (a 3D play's picture too, but not its controls: `sr-own`), a swipe
// either way, the arrow keys and space, the arrows beside it on a computer,
// Esc or the cross to close. Full screen on a
// phone, a tall card on a desktop (public/css/season-review.scss). Each slide
// is laid out like one of the game's own pages - a heading, the theme's
// colors, plain tables - with team colors where a man's face or a team's logo
// stands. The Season in Review's (SeasonReview.tsx) and the Nightly Recap's
// (NightlyRecap/RecapStory.tsx).

export type StorySlide = {
	key: string;
	body: ReactNode;
	// Its own name over it, not the story's.
	title?: ReactNode;
	// Its own buttons, by the cross.
	actions?: ReactNode;
};

// To a slide by its key, from inside another.
const StoryTurn = createContext<(key: string) => void>(() => {});
export const useStoryTurn = () => useContext(StoryTurn);

// How far across a finger goes, at least, for a swipe - and how much of it
// across, not up or down - and how near the edge of the screen it is the
// phone's own (Safari's back).
const SWIPE_PX = 45;
const SWIPE_ACROSS = 1.6;
const SCREEN_EDGE_PX = 22;

// A part of a slide with controls of its own - a 3D play, `sr-own` - its
// controls' box, their menus, or the play gone full size. (The picture itself
// is the slide's like the rest of it: a 3D play fills most of a phone's
// slide, and the story would be stuck on it.)
const hasOwnTouch = (target: HTMLElement) =>
	target.closest(".sr-own") !== null &&
	target.closest(".gamecast-controls, .gamecast-court-big, .dropdown-menu") !==
		null;

const Arrow = ({ back, onClick }: { back?: boolean; onClick: () => void }) => (
	<button
		type="button"
		className={back ? "sr-arrow sr-arrow-back" : "sr-arrow sr-arrow-next"}
		title={back ? "Previous" : "Next"}
		aria-label={back ? "Previous" : "Next"}
		onClick={(event) => {
			event.stopPropagation();
			onClick();
		}}
	>
		<svg viewBox="0 0 16 16" aria-hidden>
			<path
				d={back ? "M10.5 2.5 5 8l5.5 5.5" : "M5.5 2.5 11 8l-5.5 5.5"}
				fill="none"
				stroke="currentColor"
				strokeWidth="2"
				strokeLinecap="round"
				strokeLinejoin="round"
			/>
		</svg>
	</button>
);

// His whole face (never cut) on his team's color, its logo faint behind, as
// the league hub has them: big on a slide of his own, small in a table's row.
export const StoryFace = ({
	pid,
	season,
	size = "row",
	team,
}: {
	pid: number;
	season: number;
	size?: "lg" | "md" | "row";
	// His team's look, when the slide knows it (else the face's own).
	team?: { imgURL?: string; colors?: string[] };
}) => {
	const { lid, teamInfoCache } = useLocal(["lid", "teamInfoCache"]);
	const face = usePlayerFace(pid, season, lid);
	const colors = team?.colors ?? face?.colors;
	const logo =
		team?.imgURL ??
		(face?.tid !== undefined ? teamInfoCache[face.tid]?.imgURL : undefined);
	return (
		<div className={`sr-pic sr-pic-${size}`} style={teamVars(colors)}>
			<PicLogo url={logo} />
			<Picture pid={pid} season={season} />
		</div>
	);
};

export const StoryLogo = ({
	team,
	className,
}: {
	team: { imgURL: string | undefined };
	className: string;
}) =>
	team.imgURL ? <img className={className} src={team.imgURL} alt="" /> : null;

// A team's logo on its own color, across the top of a slide about it.
export const StoryBanner = ({
	team,
}: {
	team: { imgURL: string | undefined; colors?: string[] };
}) => (
	<div className="sr-banner" style={teamVars(team.colors) as CSSProperties}>
		<StoryLogo team={team} className="sr-banner-logo" />
	</div>
);

export const StoryPlayer = ({
	title,
	slides,
	loading = false,
	empty,
	startAt,
	className,
	dark = false,
	onClose,
}: {
	// Its own look over the shell's (the Nightly Recap's team colors).
	className?: string;
	// On the dark theme, whatever the page's.
	dark?: boolean;
	// The story's name, over every slide.
	title: ReactNode;
	slides: StorySlide[];
	// Its slides still on their way.
	loading?: boolean;
	// Said when there turned out to be none.
	empty: string;
	// The slide (by key) it opens on: its first unless said.
	startAt?: string;
	onClose: () => void;
}) => {
	const count = slides.length;
	// (Unturned yet, on the slide it opens on - known once its slides are in.)
	const [turned, setIndex] = useState<number | undefined>();
	const index =
		turned ??
		Math.max(
			0,
			slides.findIndex((s) => s.key === startAt),
		);

	const go = useCallback(
		(step: number) => {
			const next = index + step;
			if (next < count) {
				setIndex(Math.max(0, next));
			} else if (count > 0) {
				// Past the last slide, the story is over.
				onClose();
			}
		},
		[count, index, onClose],
	);

	const turnTo = useCallback(
		(key: string) => {
			const to = slides.findIndex((s) => s.key === key);
			if (to >= 0) {
				setIndex(to);
			}
		},
		[slides],
	);

	const touch = useRef<{ x: number; y: number } | undefined>(undefined);

	useEffect(() => {
		const onKey = (event: KeyboardEvent) => {
			if (event.key === "Escape") {
				onClose();
			} else if (event.key === "ArrowRight" || event.key === " ") {
				event.preventDefault();
				go(1);
			} else if (event.key === "ArrowLeft") {
				event.preventDefault();
				go(-1);
			}
		};
		document.addEventListener("keydown", onKey);
		return () => {
			document.removeEventListener("keydown", onKey);
		};
	}, [go, onClose]);

	// The page behind stays put while the story is up.
	useEffect(() => {
		const overflow = document.body.style.overflow;
		document.body.style.overflow = "hidden";
		return () => {
			document.body.style.overflow = overflow;
		};
	}, []);

	const slide = slides[Math.min(index, count - 1)];

	return createPortal(
		// eslint-disable-next-line jsx-a11y/click-events-have-key-events, jsx-a11y/no-static-element-interactions -- The keys (arrows, space, Esc) are listened for on the document
		<div
			className="sr-backdrop"
			onClick={(event) => {
				// (Only round the story. A click in it is not stopped on its way
				// here: its links are followed by the router, listening on the
				// document (router/index.ts) - unheard there, the browser loaded
				// the whole game again.)
				if (event.target === event.currentTarget) {
					onClose();
				}
			}}
		>
			{/* eslint-disable-next-line jsx-a11y/click-events-have-key-events, jsx-a11y/no-static-element-interactions -- As above */}
			<div
				className={className ? `sr-story ${className}` : "sr-story"}
				data-bs-theme={dark ? "dark" : undefined}
				onClick={(event) => {
					// (A link or a button is not a turn of the page.)
					const target = event.target as HTMLElement;
					const link = target.closest<HTMLAnchorElement>(
						'a[href]:not([role="button"])',
					);
					if (link) {
						// (Followed: the story closes behind it, as it may be open
						// over that very page. In a new tab, it stays.)
						if (
							!link.target.startsWith("_") &&
							!event.metaKey &&
							!event.ctrlKey &&
							!event.shiftKey
						) {
							onClose();
						}
						return;
					}
					if (target.closest("a, button") || hasOwnTouch(target)) {
						return;
					}
					const box = event.currentTarget.getBoundingClientRect();
					go(event.clientX - box.left < box.width * 0.3 ? -1 : 1);
				}}
				onTouchStart={(event) => {
					const finger = event.touches[0];
					touch.current =
						finger &&
						event.touches.length === 1 &&
						finger.clientX > SCREEN_EDGE_PX &&
						finger.clientX < window.innerWidth - SCREEN_EDGE_PX &&
						!hasOwnTouch(event.target as HTMLElement)
							? { x: finger.clientX, y: finger.clientY }
							: undefined;
				}}
				onTouchEnd={(event) => {
					const from = touch.current;
					touch.current = undefined;
					const finger = event.changedTouches[0];
					if (!from || !finger) {
						return;
					}
					const dx = finger.clientX - from.x;
					const dy = finger.clientY - from.y;
					if (
						Math.abs(dx) >= SWIPE_PX &&
						Math.abs(dx) >= SWIPE_ACROSS * Math.abs(dy)
					) {
						go(dx < 0 ? 1 : -1);
					}
				}}
				onTouchCancel={() => {
					touch.current = undefined;
				}}
			>
				<div className="sr-bars">
					{slides.map((s, i) => (
						<span
							key={s.key}
							className={i <= index ? "sr-bar sr-bar-on" : "sr-bar"}
						/>
					))}
				</div>
				<div className="sr-head">
					<div className="sr-head-title">{slide?.title ?? title}</div>
					{slide?.actions}
					<button
						type="button"
						className="btn-close"
						aria-label="Close"
						onClick={onClose}
					/>
				</div>
				<div className="sr-slide" key={slide?.key}>
					{loading ? (
						<div className="sr-center text-body-secondary">Loading…</div>
					) : count === 0 ? (
						<div className="sr-center text-body-secondary">{empty}</div>
					) : (
						<StoryTurn value={turnTo}>{slide?.body}</StoryTurn>
					)}
				</div>
			</div>
			{count > 0 ? (
				<>
					{index > 0 ? <Arrow back onClick={() => go(-1)} /> : null}
					{index < count - 1 ? <Arrow onClick={() => go(1)} /> : null}
				</>
			) : null}
		</div>,
		document.body,
	);
};
