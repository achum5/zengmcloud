import {
	useEffect,
	useLayoutEffect,
	useRef,
	useState,
	type ReactNode,
} from "react";
import {
	KEY_PLAY_LIMITS,
	KEY_PLAY_PRESETS,
	parseKeyPlays,
	setKeyPlays,
	type KeyPlaySettings,
} from "./court3d/keyPlays.ts";
import { CAMERA_ZOOM, getCamera, setCamera } from "./court3d/cameraSetting.ts";
import { setPacing, usePacing } from "./court3d/pacing.ts";
import { COURT3D_SPEEDS, type Court3DSpeed } from "./court3d/setting.ts";

// THE 3D GAME'S SETTINGS, under the gear, the way a video player has them: a
// short list of what is set to what, each opening the list of what it can
// be. How to watch it (every play, the key plays, the condensed game), how
// fast, how far in the camera is, whose broadcast it's on. Saved on this
// device - the broadcast, for this game only.

export type BroadcastPick = {
	// The game's teams, visitors first.
	teams: { tid: number; abbrev: string; name: string }[];
	// Whose broadcast it's on.
	tid: number;
	onChange: (tid: number) => void;
};

type Page = "main" | "watch" | "minutes" | "close" | "speed" | "zoom" | "tv";

const Chevron = () => (
	<svg
		className="watch-menu-chevron"
		width="12"
		height="12"
		viewBox="0 0 16 16"
		fill="currentColor"
		aria-hidden="true"
	>
		<path d="M4.646 1.646a.5.5 0 0 1 .708 0l6 6a.5.5 0 0 1 0 .708l-6 6a.5.5 0 0 1-.708-.708L10.293 8 4.646 2.354a.5.5 0 0 1 0-.708" />
	</svg>
);

const Check = ({ on }: { on: boolean }) => (
	<span className="watch-menu-check" aria-hidden="true">
		{on ? (
			<svg width="14" height="14" viewBox="0 0 16 16" fill="currentColor">
				<path d="M13.854 3.646a.5.5 0 0 1 0 .708l-7 7a.5.5 0 0 1-.708 0l-3.5-3.5a.5.5 0 1 1 .708-.708L6.5 10.293l6.646-6.647a.5.5 0 0 1 .708 0" />
			</svg>
		) : null}
	</span>
);

const GearIcon = () => (
	<svg
		width="16"
		height="16"
		viewBox="0 0 16 16"
		fill="currentColor"
		aria-hidden="true"
		style={{ display: "block" }}
	>
		<path d="M8 4.754a3.246 3.246 0 1 0 0 6.492 3.246 3.246 0 0 0 0-6.492M5.754 8a2.246 2.246 0 1 1 4.492 0 2.246 2.246 0 0 1-4.492 0" />
		<path d="M9.796 1.343c-.527-1.79-3.065-1.79-3.592 0l-.094.319a.873.873 0 0 1-1.255.52l-.292-.16c-1.64-.892-3.433.902-2.54 2.541l.159.292a.873.873 0 0 1-.52 1.255l-.319.094c-1.79.527-1.79 3.065 0 3.592l.319.094a.873.873 0 0 1 .52 1.255l-.16.292c-.892 1.64.901 3.434 2.541 2.54l.292-.159a.873.873 0 0 1 1.255.52l.094.319c.527 1.79 3.065 1.79 3.592 0l.094-.319a.873.873 0 0 1 1.255-.52l.292.16c1.64.893 3.434-.902 2.54-2.541l-.159-.292a.873.873 0 0 1 .52-1.255l.319-.094c1.79-.527 1.79-3.065 0-3.592l-.319-.094a.873.873 0 0 1-.52-1.255l.16-.292c.893-1.64-.902-3.433-2.541-2.54l-.292.159a.873.873 0 0 1-1.255-.52zm-2.633.283c.246-.835 1.428-.835 1.674 0l.094.319a1.873 1.873 0 0 0 2.693 1.115l.291-.16c.764-.415 1.6.42 1.184 1.185l-.159.292a1.873 1.873 0 0 0 1.116 2.692l.318.094c.835.246.835 1.428 0 1.674l-.319.094a1.873 1.873 0 0 0-1.115 2.693l.16.291c.415.764-.42 1.6-1.185 1.184l-.291-.159a1.873 1.873 0 0 0-2.693 1.116l-.094.318c-.246.835-1.428.835-1.674 0l-.094-.319a1.873 1.873 0 0 0-2.692-1.115l-.292.16c-.764.415-1.6-.42-1.184-1.185l.159-.291A1.873 1.873 0 0 0 1.945 8.93l-.319-.094c-.835-.246-.835-1.428 0-1.674l.319-.094A1.873 1.873 0 0 0 3.06 4.377l-.16-.292c-.415-.764.42-1.6 1.185-1.184l.292.159a1.873 1.873 0 0 0 2.692-1.115z" />
	</svg>
);

const zoomText = (z: number) => `${z.toFixed(2).replace(/0$/, "")}x`;

const WatchMenu = ({
	keyPlays,
	onKeyPlays,
	condensed,
	onCondensed,
	speed,
	onSpeed,
	broadcast,
	label,
	buttonClassName = "btn btn-link p-0 ms-2 border-0 text-body-secondary lh-1 d-inline-flex align-items-center",
}: {
	keyPlays: KeyPlaySettings;
	onKeyPlays: (value: KeyPlaySettings) => void;
	// The condensed game (see court3d/condensed.ts) - basketball's only.
	condensed?: boolean;
	onCondensed?: (on: boolean) => void;
	speed: Court3DSpeed;
	onSpeed: (speed: Court3DSpeed) => void;
	// A game on its teams' own broadcasts: whose to watch it on.
	broadcast?: BroadcastPick;
	// Beside the gear.
	label?: ReactNode;
	buttonClassName?: string;
}) => {
	const basketball = __SPORT === "basketball";
	const [open, setOpen] = useState(false);
	const [page, setPage] = useState<Page>("main");
	const rootRef = useRef<HTMLDivElement | null>(null);
	const panelRef = useRef<HTMLDivElement | null>(null);
	// How tall the list can be: inside the picture it is laid over, or the
	// window.
	const [maxHeight, setMaxHeight] = useState<number | undefined>();
	// How far right of the gear it is moved to stay on the screen (the gear
	// at the left, in the old layout on a phone).
	const [nudge, setNudge] = useState(0);
	// What is typed in each number box, while it is being typed - so the box
	// can be emptied to type a new number over it.
	const [typed, setTyped] = useState<
		Partial<Record<"closePoints" | "closeMinutes", string>>
	>({});
	// How far in the court's camera is (see cameraSetting.ts) - the court
	// reads it as it draws, so it moves as the slider does.
	const [zoom, setZoom] = useState(() => getCamera().zoom);
	// Whole possessions, or on to the last seconds before the action (see
	// pacing.ts) - read by the court as it draws.
	const { whole } = usePacing();

	const close = () => {
		setOpen(false);
		setPage("main");
	};

	// Shut by a tap anywhere else, or Escape.
	useEffect(() => {
		if (!open) {
			return;
		}
		const down = (event: PointerEvent) => {
			if (!rootRef.current?.contains(event.target as Node)) {
				close();
			}
		};
		const key = (event: KeyboardEvent) => {
			if (event.key === "Escape") {
				close();
			}
		};
		document.addEventListener("pointerdown", down, true);
		document.addEventListener("keydown", key);
		return () => {
			document.removeEventListener("pointerdown", down, true);
			document.removeEventListener("keydown", key);
		};
	}, [open]);

	useLayoutEffect(() => {
		const panel = panelRef.current;
		if (!open || !panel) {
			return;
		}
		const top = panel.getBoundingClientRect().top;
		const picture = panel.closest(".gamecast-court-picture");
		const bottom = picture
			? picture.getBoundingClientRect().bottom - 6
			: window.innerHeight - 8;
		setMaxHeight(Math.max(140, Math.floor(bottom - top)));
		const root = rootRef.current;
		if (root) {
			const left = root.getBoundingClientRect().right - panel.offsetWidth;
			setNudge(left < 8 ? Math.ceil(8 - left) : 0);
		}
	}, [open, page]);

	const setKeys = (next: Partial<KeyPlaySettings>) => {
		const v = parseKeyPlays({ ...keyPlays, ...next });
		setKeyPlays(v);
		onKeyPlays(v);
	};
	const mode: "all" | "key" | "condensed" = keyPlays.on
		? "key"
		: condensed
			? "condensed"
			: "all";
	const pick = (next: typeof mode) => {
		if (next === "key") {
			setKeys({ on: true });
			onCondensed?.(false);
		} else {
			if (keyPlays.on) {
				setKeys({ on: false });
			}
			onCondensed?.(next === "condensed");
		}
	};
	const modeText = {
		all: "Every play",
		key: "Key plays",
		condensed: "Condensed",
	};
	const minutes: number[] = [...KEY_PLAY_PRESETS];
	if (!minutes.includes(keyPlays.minutes)) {
		minutes.push(keyPlays.minutes);
		minutes.sort((a, b) => a - b);
	}
	const tvTeam = broadcast?.teams.find((t) => t.tid === broadcast.tid);

	// A line of the first list: what it is, what it's set to, and on into it.
	const row = (to: Page, name: string, value: ReactNode) => (
		<button
			type="button"
			className="watch-menu-row"
			onClick={() => {
				setPage(to);
			}}
		>
			<span className="watch-menu-name">{name}</span>
			<span className="watch-menu-value">{value}</span>
			<Chevron />
		</button>
	);
	// A list's heading, and back out of it.
	const back = (name: string) => (
		<button
			type="button"
			className="watch-menu-row watch-menu-back"
			onClick={() => {
				setPage("main");
			}}
		>
			<svg
				width="12"
				height="12"
				viewBox="0 0 16 16"
				fill="currentColor"
				aria-hidden="true"
			>
				<path d="M11.354 1.646a.5.5 0 0 1 0 .708L5.707 8l5.647 5.646a.5.5 0 0 1-.708.708l-6-6a.5.5 0 0 1 0-.708l6-6a.5.5 0 0 1 .708 0" />
			</svg>
			<span className="watch-menu-name">{name}</span>
		</button>
	);
	// One of what it can be.
	const choice = (
		key: string | number,
		text: ReactNode,
		on: boolean,
		onPick: () => void,
	) => (
		<button
			key={key}
			type="button"
			role="menuitemradio"
			aria-checked={on}
			className="watch-menu-row"
			onClick={() => {
				onPick();
				setPage("main");
			}}
		>
			<Check on={on} />
			<span className="watch-menu-name">{text}</span>
		</button>
	);
	const number = (
		key: "closePoints" | "closeMinutes",
		name: string,
		unit: string,
		step: number,
	) => (
		<label className="watch-menu-row watch-menu-field">
			<span className="watch-menu-name">{name}</span>
			<input
				type="number"
				inputMode={step < 1 ? "decimal" : "numeric"}
				className="form-control form-control-sm"
				min={KEY_PLAY_LIMITS[key][0]}
				max={KEY_PLAY_LIMITS[key][1]}
				step={step}
				value={typed[key] ?? keyPlays[key]}
				onChange={(e) => {
					const text = e.target.value;
					setTyped((t) => ({ ...t, [key]: text }));
					const n = Number.parseFloat(text);
					if (Number.isFinite(n)) {
						setKeys({ [key]: n });
					}
				}}
				// (Left empty, or out of range: back to what was saved.)
				onBlur={() => {
					setTyped((t) => ({ ...t, [key]: undefined }));
				}}
			/>
			<span className="watch-menu-unit">{unit}</span>
		</label>
	);

	let body: ReactNode;
	if (page === "watch") {
		body = (
			<>
				{back("Watch")}
				{choice("all", modeText.all, mode === "all", () => pick("all"))}
				{choice("key", modeText.key, mode === "key", () => pick("key"))}
				{onCondensed
					? choice("condensed", modeText.condensed, mode === "condensed", () =>
							pick("condensed"),
						)
					: null}
				{basketball && mode !== "condensed" ? (
					<label className="watch-menu-row watch-menu-field watch-menu-split">
						<span className="watch-menu-name">Fast-forward to the action</span>
						<span className="form-switch d-flex">
							<input
								type="checkbox"
								role="switch"
								className="form-check-input m-0"
								checked={!whole}
								onChange={(e) => {
									setPacing({ whole: !e.target.checked });
								}}
							/>
						</span>
					</label>
				) : null}
			</>
		);
	} else if (page === "minutes") {
		body = (
			<>
				{back("Length")}
				{minutes.map((m) =>
					choice(m, `${m} min`, m === keyPlays.minutes, () =>
						setKeys({ minutes: m }),
					),
				)}
			</>
		);
	} else if (page === "close") {
		body = (
			<>
				{back("Close game")}
				{number("closePoints", "Within", "pts", 1)}
				{number("closeMinutes", "Last", "min", 0.5)}
			</>
		);
	} else if (page === "speed") {
		body = (
			<>
				{back("Speed")}
				{COURT3D_SPEEDS.map((s) =>
					choice(s, `${s}x`, s === speed, () => onSpeed(s)),
				)}
			</>
		);
	} else if (page === "zoom") {
		body = (
			<>
				{back("Camera zoom")}
				<div className="watch-menu-row watch-menu-field">
					<input
						type="range"
						className="form-range"
						aria-label="Camera zoom"
						min={CAMERA_ZOOM.min}
						max={CAMERA_ZOOM.max}
						step={CAMERA_ZOOM.step}
						value={zoom}
						onChange={(e) => {
							const z = Number(e.target.value);
							setZoom(z);
							setCamera({ zoom: z });
						}}
					/>
					<span className="watch-menu-value">{zoomText(zoom)}</span>
				</div>
			</>
		);
	} else if (page === "tv" && broadcast) {
		body = (
			<>
				{back("Broadcast")}
				{broadcast.teams.map((t) =>
					choice(t.tid, t.name || t.abbrev, t.tid === broadcast.tid, () =>
						broadcast.onChange(t.tid),
					),
				)}
			</>
		);
	} else {
		body = (
			<>
				{row("watch", "Watch", modeText[mode])}
				{mode === "key" ? (
					<>
						{row("minutes", "Length", `${keyPlays.minutes} min`)}
						{row(
							"close",
							"Close game",
							`${keyPlays.closePoints} pts, ${keyPlays.closeMinutes} min`,
						)}
					</>
				) : null}
				{row("speed", "Speed", `${speed}x`)}
				{basketball ? row("zoom", "Camera zoom", zoomText(zoom)) : null}
				{broadcast && tvTeam ? row("tv", "Broadcast", tvTeam.abbrev) : null}
			</>
		);
	}

	return (
		<div ref={rootRef} className="watch-menu">
			<button
				type="button"
				className={buttonClassName}
				title="Settings"
				aria-haspopup="menu"
				aria-expanded={open}
				onClick={() => {
					if (open) {
						close();
					} else {
						setOpen(true);
					}
				}}
			>
				{label}
				<GearIcon />
			</button>
			{open ? (
				<div
					ref={panelRef}
					className="watch-menu-panel"
					role="menu"
					style={{
						...(maxHeight === undefined ? {} : { maxHeight }),
						...(nudge > 0 ? { right: -nudge } : {}),
					}}
				>
					{body}
				</div>
			) : null}
		</div>
	);
};

export default WatchMenu;
