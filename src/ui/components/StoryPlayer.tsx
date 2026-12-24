import {
	useCallback,
	useEffect,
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
// else on (a 3D play's picture too, but not its controls: `sr-own`), the
// arrow keys and space too, Esc or the cross to close. Full screen on a
// phone, a tall card on a desktop (public/css/season-review.scss). Each slide
// is laid out like one of the game's own pages - a heading, the theme's
// colors, plain tables - with team colors where a man's face or a team's logo
// stands. The Season in Review's (SeasonReview.tsx) and the Nightly Recap's
// (NightlyRecap/RecapStory.tsx).

export type StorySlide = {
	key: string;
	body: ReactNode;
	// Its own buttons, by the cross.
	actions?: ReactNode;
};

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
					// (A link or a button is not a turn of the page, nor in a part
					// of the slide with controls of its own - a 3D play, `sr-own` -
					// its controls' box, their menus, or the play gone full size.
					// The picture itself is the slide's like the rest of it: a 3D
					// play fills most of a phone's slide, and the story would be
					// stuck on it.)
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
					if (
						target.closest("a, button") ||
						(target.closest(".sr-own") &&
							target.closest(
								".gamecast-controls, .gamecast-court-big, .dropdown-menu",
							))
					) {
						return;
					}
					const box = event.currentTarget.getBoundingClientRect();
					go(event.clientX - box.left < box.width * 0.3 ? -1 : 1);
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
					<div className="sr-head-title">{title}</div>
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
						slide?.body
					)}
				</div>
			</div>
		</div>,
		document.body,
	);
};
