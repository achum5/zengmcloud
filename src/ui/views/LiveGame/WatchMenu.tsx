import {
	Fragment,
	lazy,
	Suspense,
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
import {
	CAMERA_AROUND,
	CAMERA_BACK,
	CAMERA_HEIGHT,
	CAMERA_LENS,
	CAMERA_SPOTS,
	CAMERA_ZOOM,
	getCamera,
	onCamera,
	setCamera,
	tweakCamera,
	type CameraSettings,
	type CameraTweak,
} from "./court3d/cameraSetting.ts";
import { backMost, lensOf, SPOT_NAMES, standOf } from "./court3d/cameraView.ts";
import { setPacing, usePacing } from "./court3d/pacing.ts";
import { COURT3D_SPEEDS } from "./court3d/setting.ts";
import { useCourt3DSpeed } from "./court3d/speedSetting.ts";

// (With every seat of the building, and its sections' names: only for whoever
// goes looking for one.)
const SeatPicker = lazy(() => import("./SeatPicker.tsx"));
const SeatName = lazy(() =>
	import("./SeatPicker.tsx").then((m) => ({ default: m.SeatName })),
);

// THE 3D GAME'S SETTINGS, under the gear, the way a video player has them: a
// short list of what is set to what, each opening the list of what it can
// be. How fast (one speed for every 3D picture on this device: see
// speedSetting.ts) and the camera (where it stands, what it follows, how far
// in) wherever a game is shown in 3D - and a picture's own: for a game, how
// to watch it (every play, the key plays, the condensed game) and whose
// broadcast it's on; for the Nightly Recap, its length (see `lists`). Saved
// on this device - the broadcast, for this game only.

export type BroadcastPick = {
	// The game's teams, visitors first.
	teams: { tid: number; abbrev: string; name: string }[];
	// Whose broadcast it's on.
	tid: number;
	onChange: (tid: number) => void;
};

// The men the camera can follow, each side's (visitors first).
export type FollowTeam = {
	abbrev: string;
	players: { pid: number; name: string }[];
};

// One more of a picture's own settings: a line of the first list, opening
// the list of what it can be (the Nightly Recap's length).
export type WatchList = {
	key: string;
	name: string;
	value: ReactNode;
	choices: {
		key: string;
		text: ReactNode;
		on: boolean;
		onPick: () => void;
	}[];
};

type Page =
	| "main"
	| "watch"
	| "minutes"
	| "close"
	| "speed"
	| "camera"
	| "spot"
	| "follow"
	| "tv"
	| `list:${string}`;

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
const lastName = (name: string) => name.split(" ").slice(1).join(" ") || name;

export type WatchMenuProps = {
	// How to watch a game (every play or the key plays) - a game's only.
	keyPlays?: KeyPlaySettings;
	onKeyPlays?: (value: KeyPlaySettings) => void;
	// The condensed game (see court3d/condensed.ts) - basketball's only.
	condensed?: boolean;
	onCondensed?: (on: boolean) => void;
	// Its speed not this device's to pick (a league-mate's game, followed:
	// it goes at theirs).
	fixedSpeed?: boolean;
	// The picture's own other settings, over the speed.
	lists?: WatchList[];
	// A game on its teams' own broadcasts: whose to watch it on.
	broadcast?: BroadcastPick;
	// Whom the camera can follow.
	followable?: FollowTeam[];
	// Beside the gear.
	label?: ReactNode;
	buttonClassName?: string;
};

const WatchMenu = ({
	keyPlays,
	onKeyPlays,
	condensed,
	onCondensed,
	fixedSpeed,
	lists,
	broadcast,
	followable,
	label,
	buttonClassName = "btn btn-link p-0 ms-2 border-0 text-body-secondary lh-1 d-inline-flex align-items-center",
}: WatchMenuProps) => {
	const basketball = __SPORT === "basketball";
	const [speed, setSpeed] = useCourt3DSpeed();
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
	// The court's camera (see cameraSetting.ts) - the court reads it as it
	// draws, so it moves as the sliders do.
	const [cam, setCam] = useState<CameraSettings>(getCamera);
	useEffect(() => onCamera(setCam), []);
	// Whole possessions, or on to the last seconds before the action (see
	// pacing.ts) - read by the court as it draws.
	const { whole } = usePacing();

	// The chart of the building's seats, open over it all.
	const [seating, setSeating] = useState(false);
	const pickSeat = () => {
		close();
		setSeating(true);
	};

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
		if (!keyPlays) {
			return;
		}
		const v = parseKeyPlays({ ...keyPlays, ...next });
		setKeyPlays(v);
		onKeyPlays?.(v);
	};
	const mode: "all" | "key" | "condensed" = keyPlays?.on
		? "key"
		: condensed
			? "condensed"
			: "all";
	const pick = (next: typeof mode) => {
		if (next === "key") {
			setKeys({ on: true });
			onCondensed?.(false);
		} else {
			if (keyPlays?.on) {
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
	if (keyPlays && !minutes.includes(keyPlays.minutes)) {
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
	const back = (name: string, to: Page = "main") => (
		<button
			type="button"
			className="watch-menu-row watch-menu-back"
			onClick={() => {
				setPage(to);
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
		then: Page = "main",
	) => (
		<button
			key={key}
			type="button"
			role="menuitemradio"
			aria-checked={on}
			className="watch-menu-row"
			onClick={() => {
				onPick();
				setPage(then);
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
				value={typed[key] ?? keyPlays?.[key]}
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

	// The camera: where it stands (and as moved), what it follows.
	const seated = cam.spot === "seat";
	const stand = seated ? undefined : standOf(cam);
	const lens = lensOf(cam);
	const broadcastCam = cam.spot === "broadcast";
	const tweaked = cam.tweaks[cam.spot] !== undefined;
	const followed =
		cam.follow === undefined
			? undefined
			: followable
					?.flatMap((t) => t.players)
					.find((pl) => pl.pid === cam.follow);
	const tweak = (t: CameraTweak) => {
		tweakCamera(cam.spot, t);
	};
	const slider = (
		name: string,
		range: { min: number; max: number; step: number },
		value: number,
		text: string,
		onChange: (v: number) => void,
	) => (
		<label className="watch-menu-row watch-menu-field watch-menu-slider">
			<span className="watch-menu-name">{name}</span>
			<input
				type="range"
				className="form-range"
				min={range.min}
				max={range.max}
				step={range.step}
				value={value}
				onChange={(e) => {
					onChange(Number(e.target.value));
				}}
			/>
			<span className="watch-menu-value">{text}</span>
		</label>
	);

	const list = page.startsWith("list:")
		? lists?.find((l) => `list:${l.key}` === page)
		: undefined;

	let body: ReactNode;
	if (list) {
		body = (
			<>
				{back(list.name)}
				{list.choices.map((c) => choice(c.key, c.text, c.on, c.onPick))}
			</>
		);
	} else if (page === "watch") {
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
	} else if (page === "minutes" && keyPlays) {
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
					choice(s, `${s}x`, s === speed, () => setSpeed(s)),
				)}
			</>
		);
	} else if (page === "camera") {
		body = (
			<>
				{back("Camera")}
				{row("spot", "Spot", SPOT_NAMES[cam.spot])}
				{seated ? (
					<button type="button" className="watch-menu-row" onClick={pickSeat}>
						<span className="watch-menu-name">Section</span>
						<span className="watch-menu-value">
							<Suspense fallback={null}>
								<SeatName place={cam.seat} />
							</Suspense>
						</span>
						<Chevron />
					</button>
				) : null}
				{followable
					? row(
							"follow",
							"Follow",
							followed ? lastName(followed.name) : "The play",
						)
					: null}
				{broadcastCam
					? slider("Zoom", CAMERA_ZOOM, cam.zoom, zoomText(cam.zoom), (z) => {
							setCamera({ zoom: z });
						})
					: slider("Zoom", CAMERA_LENS, lens, zoomText(lens), (z) => {
							tweak({ lens: z });
						})}
				{stand ? (
					<>
						{slider(
							"Height",
							CAMERA_HEIGHT,
							stand.height,
							`${Math.round(stand.height)} ft`,
							(v) => {
								tweak({ height: v });
							},
						)}
						{slider(
							"Distance",
							{ ...CAMERA_BACK, max: backMost(stand.around) },
							stand.back,
							`${Math.round(stand.back)} ft`,
							(v) => {
								tweak({ back: v });
							},
						)}
						{slider(
							"Angle",
							CAMERA_AROUND,
							stand.around,
							`${Math.round(stand.around)}°`,
							(v) => {
								tweak({ around: v });
							},
						)}
						{stand.over ? null : (
							<label className="watch-menu-row watch-menu-field">
								<span className="watch-menu-name">Switch ends</span>
								<span className="form-switch d-flex">
									<input
										type="checkbox"
										role="switch"
										className="form-check-input m-0"
										checked={!!stand.ends}
										onChange={(e) => {
											tweak({ ends: e.target.checked });
										}}
									/>
								</span>
							</label>
						)}
						{tweaked ? (
							<button
								type="button"
								className="watch-menu-row watch-menu-split"
								onClick={() => {
									tweakCamera(cam.spot, undefined);
								}}
							>
								<span className="watch-menu-name">
									Reset {SPOT_NAMES[cam.spot]}
								</span>
							</button>
						) : null}
					</>
				) : null}
			</>
		);
	} else if (page === "spot") {
		body = (
			<>
				{back("Spot", "camera")}
				{CAMERA_SPOTS.map((spot) =>
					choice(
						spot,
						SPOT_NAMES[spot],
						spot === cam.spot,
						() => {
							if (spot === "seat") {
								pickSeat();
							} else {
								setCamera({ spot });
							}
						},
						"camera",
					),
				)}
			</>
		);
	} else if (page === "follow" && followable) {
		body = (
			<>
				{back("Follow", "camera")}
				{choice(
					"play",
					"The play",
					cam.follow === undefined,
					() => {
						setCamera({ follow: undefined });
					},
					"camera",
				)}
				{followable.map((t) => (
					<div key={t.abbrev} role="group" aria-label={t.abbrev}>
						<div className="watch-menu-row watch-menu-head">{t.abbrev}</div>
						{t.players.map((pl) =>
							choice(
								pl.pid,
								pl.name,
								pl.pid === cam.follow,
								() => {
									setCamera({ follow: pl.pid });
								},
								"camera",
							),
						)}
					</div>
				))}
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
				{keyPlays ? row("watch", "Watch", modeText[mode]) : null}
				{keyPlays && mode === "key" ? (
					<>
						{row("minutes", "Length", `${keyPlays.minutes} min`)}
						{row(
							"close",
							"Close game",
							`${keyPlays.closePoints} pts, ${keyPlays.closeMinutes} min`,
						)}
					</>
				) : null}
				{lists?.map((l) => (
					<Fragment key={l.key}>
						{row(`list:${l.key}`, l.name, l.value)}
					</Fragment>
				))}
				{fixedSpeed ? null : row("speed", "Speed", `${speed}x`)}
				{basketball
					? row(
							"camera",
							"Camera",
							followed
								? `${SPOT_NAMES[cam.spot]}, ${lastName(followed.name)}`
								: SPOT_NAMES[cam.spot],
						)
					: null}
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
			{seating ? (
				<Suspense fallback={null}>
					<SeatPicker
						onHide={() => {
							setSeating(false);
						}}
					/>
				</Suspense>
			) : null}
		</div>
	);
};

export default WatchMenu;
