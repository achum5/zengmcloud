import { useCallback, type ReactNode } from "react";
import { Dropdown } from "react-bootstrap";
import type { FastForward } from "../../components/PlayPauseNext.tsx";
import {
	formatKeyboardShortcut,
	useKeyboardShortcuts,
} from "../../util/keyboardShortcuts.ts";
import { useLocal } from "../../util/local.ts";
import SoundButton from "./court3d/sound/SoundButton.tsx";
import { SOUND_SHOWN } from "./court3d/sound/setting.ts";
import WatchMenu, { type WatchMenuProps } from "./WatchMenu.tsx";

// THE CONTROLS OF EVERY 3D PICTURE - a game live or replayed, a player's
// highlights, the Nightly Recap, a play opened on its own: one set, in one
// order, wherever it is. Back, play or pause, on (each only where the
// picture has them), how far along, the sound, and the settings under the
// gear - the speed there for all of them, one speed on this device (see
// speedSetting.ts), and the camera - with the picture's own beside them.
// (Full size is put after them by the frame they sit in: see CourtFrame.)

// A step back or on: the game before or after in a recap, the highlight
// before or after in a player's, the game's next play.
export type CourtStep = {
	label: string;
	onClick: () => void;
	disabled?: boolean;
};

const NO_KEYS = [] as const;

const glyph = (name: string, mirrored?: boolean) => (
	<span
		className={`glyphicon glyphicon-${name}`}
		style={mirrored ? { transform: "scaleX(-1)" } : undefined}
	/>
);

export const CourtControls = ({
	paused,
	onPlay,
	onPause,
	disabled,
	again,
	back,
	rewinds,
	next,
	fastForwards,
	shortcuts,
	count,
	lead,
	menu,
}: {
	// Play and pause - left out where the picture is not this device's to
	// play (a league-mate's game, followed).
	paused?: boolean;
	onPlay?: () => void;
	onPause?: () => void;
	// Nothing left to play (the game over).
	disabled?: boolean;
	// Played through: the play button plays it again (a play on its own).
	again?: () => void;
	// A step back (see CourtStep), or back through the game, a menu of how
	// far (a game's: a minute, the quarter, the game).
	back?: CourtStep;
	rewinds?: FastForward[];
	// A step on.
	next?: CourtStep;
	// On through the game, a menu of how far (a game's).
	fastForwards?: FastForward[];
	// Played by the keyboard too (the page's one picture: a game's).
	shortcuts?: boolean;
	// How far along ("2/5"), where there is room for it.
	count?: string;
	// Before all of it (a followed game's Leave).
	lead?: ReactNode;
	// What the gear has besides the speed and the camera (see WatchMenu).
	menu?: WatchMenuProps;
}) => {
	const playable = onPlay !== undefined && onPause !== undefined;
	useKeyboardShortcuts({
		category: "playPauseNext",
		// (None at all for a picture that is not played by the keyboard: a
		// page has many of them, a game's plays each its own.)
		actions: shortcuts ? undefined : NO_KEYS,
		callback: useCallback(
			(action) => {
				if (!shortcuts || !playable || disabled) {
					return;
				}
				if (paused) {
					const option = fastForwards?.find(
						(o) => o.keyboardShortcut === action,
					);
					if (option) {
						option.onClick();
					} else if (action === "playPause") {
						(again ?? onPlay)();
					} else if (action === "next" && next && !next.disabled) {
						next.onClick();
					}
				} else if (action === "playPause") {
					onPause();
				}
			},
			[
				shortcuts,
				playable,
				disabled,
				paused,
				fastForwards,
				again,
				onPlay,
				onPause,
				next,
			],
		),
	});
	const { keyboardShortcuts: keys } = useLocal(["keyboardShortcuts"]);
	const keyOf = (action: "playPause" | "next") => {
		if (!shortcuts) {
			return "";
		}
		const text = formatKeyboardShortcut("playPauseNext", action, keys);
		return text === undefined ? "" : ` (${text})`;
	};

	let play: ReactNode = null;
	if (playable) {
		const [label, icon, onClick] = again
			? ["Watch again", "repeat", again]
			: paused
				? ["Play", "play", onPlay]
				: ["Pause", "pause", onPause];
		play = (
			<button
				type="button"
				className="btn btn-light-bordered"
				disabled={disabled}
				title={`${label}${keyOf("playPause")}`}
				aria-label={label}
				onClick={onClick}
			>
				{glyph(icon)}
			</button>
		);
	}

	const step = (s: CourtStep, icon: ReactNode, title: string) => (
		<button
			type="button"
			className="btn btn-light-bordered"
			disabled={disabled || s.disabled}
			title={title}
			aria-label={s.label}
			onClick={s.onClick}
		>
			{icon}
		</button>
	);
	const menuOf = (
		id: string,
		title: string,
		icon: ReactNode,
		items: FastForward[],
		off: boolean,
	) => (
		<Dropdown align="end">
			<Dropdown.Toggle
				id={id}
				className="btn-light-bordered"
				variant={"no-class" as any}
				disabled={off}
				title={title}
				aria-label={title}
			>
				{icon}
			</Dropdown.Toggle>
			<Dropdown.Menu>
				{items.map((item, i) => (
					<Dropdown.Item key={i} onClick={item.onClick} className="kbd-parent">
						{item.label}
						{shortcuts && item.keyboardShortcut ? (
							<span className="text-body-secondary kbd">
								{formatKeyboardShortcut(
									"playPauseNext",
									item.keyboardShortcut,
									keys,
								)}
							</span>
						) : null}
					</Dropdown.Item>
				))}
			</Dropdown.Menu>
		</Dropdown>
	);

	const transport =
		playable || back || next ? (
			<div className="btn-group">
				{rewinds && rewinds.length > 0
					? menuOf(
							"court-rewind",
							"Rewind",
							glyph("fast-backward"),
							rewinds,
							false,
						)
					: back
						? step(back, glyph("step-forward", true), back.label)
						: null}
				{play}
				{next
					? step(next, glyph("step-forward"), `${next.label}${keyOf("next")}`)
					: null}
				{fastForwards
					? menuOf(
							"court-fast-forward",
							"Fast Forward",
							glyph("fast-forward"),
							fastForwards,
							!!disabled || !paused || fastForwards.length === 0,
						)
					: null}
			</div>
		) : null;

	return (
		<>
			{lead}
			{transport}
			{count ? <span className="court-controls-count">{count}</span> : null}
			{__SPORT === "basketball" && SOUND_SHOWN ? (
				<SoundButton className="btn btn-sm btn-light-bordered" />
			) : null}
			<WatchMenu {...menu} />
		</>
	);
};
