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
import { PlayerPicture } from "./PlayerPicture.tsx";

// A STORY: slides tapped through one at a time over the page, like a phone's
// stories - the bars across the top, a tap on the left third back, anywhere
// else on (a 3D play's picture too, but not its controls: `sr-own`), the
// arrow keys and space too, Esc or the cross to close. Full
// screen on a phone, a tall card on a desktop (public/css/season-review.scss).
// The Season in Review's (SeasonReview.tsx) and the Nightly Recap's
// (NightlyRecap/RecapStory.tsx).

export type StorySlide = {
	key: string;
	// A team's colors, behind it.
	colors?: [string, string, string];
	body: ReactNode;
};

export const StoryFace = ({
	pid,
	season,
	className,
}: {
	pid: number;
	season: number;
	className: string;
}) => {
	const { lid } = useLocal(["lid"]);
	const face = usePlayerFace(pid, season, lid);
	return (
		<div className={className}>
			{face && (face.face || face.imgURL) ? (
				<PlayerPicture
					face={face.face}
					imgURL={face.imgURL}
					colors={face.colors}
					jersey={face.jersey}
					tid={face.tid}
					season={season}
				/>
			) : null}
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

// The darker of a team's first two colors behind the slide, the other as its
// stripe; a light one is darkened so white type still reads on it.
const luminance = (hex: string) => {
	const m = /^#?([\da-f]{6})$/i.exec(hex.trim());
	if (!m) {
		return 0;
	}
	const n = Number.parseInt(m[1]!, 16);
	return (
		(0.2126 * ((n >> 16) & 255) +
			0.7152 * ((n >> 8) & 255) +
			0.0722 * (n & 255)) /
		255
	);
};
const slideStyle = (
	colors: StorySlide["colors"],
): CSSProperties | undefined => {
	if (!colors) {
		return;
	}
	const [a, b, c] = colors;
	const [bg, other] = luminance(a) <= luminance(b) ? [a, b] : [b, a];
	// (Not a white stripe, when the team has a third color to use.)
	const stripe = luminance(other) > 0.9 ? c : other;
	return {
		"--sr-bg":
			luminance(bg) > 0.45 ? `color-mix(in srgb, ${bg} 45%, #000)` : bg,
		"--sr-stripe": stripe,
	} as CSSProperties;
};

export const StoryPlayer = ({
	slides,
	loading = false,
	empty,
	onClose,
}: {
	slides: StorySlide[];
	// Its slides still on their way.
	loading?: boolean;
	// Said when there turned out to be none.
	empty: string;
	onClose: () => void;
}) => {
	const [index, setIndex] = useState(0);
	const count = slides.length;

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
		<div className="sr-backdrop" onClick={onClose}>
			{/* eslint-disable-next-line jsx-a11y/click-events-have-key-events, jsx-a11y/no-static-element-interactions -- As above */}
			<div
				className="sr-story"
				style={slideStyle(slide?.colors)}
				onClick={(event) => {
					event.stopPropagation();
					// (A link or a button is not a turn of the page, nor in a part
					// of the slide with controls of its own - a 3D play, `sr-own` -
					// its controls' box, their menus, or the play gone full size.
					// The picture itself is the slide's like the rest of it: a 3D
					// play fills most of a phone's slide, and the story would be
					// stuck on it.)
					const target = event.target as HTMLElement;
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
				<button
					type="button"
					className="sr-close"
					aria-label="Close"
					onClick={onClose}
				>
					×
				</button>
				<div className="sr-slide" key={slide?.key}>
					{loading ? (
						<div className="sr-center sr-hint">Loading…</div>
					) : count === 0 ? (
						<div className="sr-center sr-hint">{empty}</div>
					) : (
						slide?.body
					)}
				</div>
			</div>
		</div>,
		document.body,
	);
};
