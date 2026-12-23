import {
	createContext,
	type CSSProperties,
	type PointerEvent,
	type ReactNode,
	type RefObject,
	useEffect,
	useLayoutEffect,
	useRef,
	useState,
} from "react";

// THE CONTROLS OVER A 3D PICTURE, the way a video player's work (the
// Nightly Recap's, a live game's or a replay's): out of sight until the
// picture is hovered or touched, and the picture full size at a tap.

// How long the controls stay up over the picture after a touch.
const CONTROLS_MS = 2500;
// Below this wide, the 3D court's picture is 4:3 (see court3d/broadcast.ts).
export const NARROW_W = 560;

// THE BOX THE 3D PICTURE IS SHOWN IN (see court3d/Picture.tsx PictureBox):
// 16:9, squarer where that would come out under NARROW_W wide - and the
// room under it on a page, none in a box of its own (a dialog's).
export const pictureBoxStyle = (narrow: boolean) =>
	({
		position: "relative",
		width: "100%",
		aspectRatio: narrow ? "4 / 3" : "16 / 9",
		background: "#040406",
		borderRadius: 6,
		overflow: "hidden",
	}) as const;
export const roomUnderPicture = (flush: boolean | undefined) =>
	flush ? undefined : "mb-3";

// The room the picture will take, while it is on its way (its code coming
// in, its game asked for and staged): that box, its shape for the width it
// has - so nothing round it moves when the picture comes. (`children`: a
// word in it meanwhile, in the middle. `clear`: over the picture, seen
// through.)
export const PictureSpace = ({
	flush,
	clear,
	children,
}: {
	flush?: boolean;
	clear?: boolean;
	children?: ReactNode;
}) => {
	const ref = useRef<HTMLDivElement | null>(null);
	const [narrow, setNarrow] = useState(false);
	useLayoutEffect(() => {
		const el = ref.current;
		if (!el) {
			return;
		}
		const measure = () => {
			setNarrow(el.clientWidth < NARROW_W);
		};
		measure();
		const sized = new ResizeObserver(measure);
		sized.observe(el);
		return () => {
			sized.disconnect();
		};
	}, []);
	return (
		<div
			ref={ref}
			className={roomUnderPicture(flush)}
			style={{
				...pictureBoxStyle(narrow),
				...(clear ? { background: "none" } : {}),
				display: "flex",
				alignItems: "center",
				justifyContent: "center",
			}}
		>
			{children}
		</div>
	);
};

// The controls hidden: still there, and still in the same place, so
// nothing moves when they come back.
const HIDDEN: CSSProperties = { opacity: 0, pointerEvents: "none" };

// Up for a moment after the mouse moves over the picture or it is touched
// (`wake`, on the picture), and all the while `hold` is (paused, not yet
// started) - and never put away under the mouse, with one of their menus
// open, or the keyboard in them.
export const useControlsUp = (hold: boolean) => {
	const [awake, setAwake] = useState(false);
	const ref = useRef<HTMLDivElement | null>(null);
	// (The mouse's, not a finger's: a touch screen's hover sticks.)
	const over = useRef(false);
	const timer = useRef<ReturnType<typeof setTimeout> | undefined>(undefined);
	const busy = () => {
		const el = ref.current;
		if (!el) {
			return false;
		}
		if (over.current || el.querySelector('[aria-expanded="true"]')) {
			return true;
		}
		try {
			return el.querySelector(":focus-visible") !== null;
		} catch {
			return false;
		}
	};
	const arm = () => {
		clearTimeout(timer.current);
		timer.current = setTimeout(() => {
			if (busy()) {
				arm();
			} else {
				setAwake(false);
			}
		}, CONTROLS_MS);
	};
	const wake = () => {
		setAwake(true);
		arm();
	};
	useEffect(() => () => clearTimeout(timer.current), []);

	const up = awake || hold;
	return {
		up,
		wake,
		// For the controls' own box.
		controls: {
			ref,
			onPointerEnter: (event: PointerEvent) => {
				if (event.pointerType === "mouse") {
					over.current = true;
				}
			},
			onPointerLeave: () => {
				over.current = false;
			},
			onFocus: wake,
		},
		hidden: up ? undefined : HIDDEN,
	};
};

// Everything `el` sits in that is stacked on its own (the court pinned to
// the top of a phone's screen, under the page's own header; anything pinned is,
// its z-index said or not) lifted over the page, till the returned undo.
const liftOver = (el: HTMLElement) => {
	const lifted: [HTMLElement, string][] = [];
	for (
		let up = el.parentElement;
		up && up !== document.body;
		up = up.parentElement
	) {
		const style = getComputedStyle(up);
		if (
			style.position === "sticky" ||
			style.position === "fixed" ||
			(style.position !== "static" && style.zIndex !== "auto")
		) {
			lifted.push([up, up.style.zIndex]);
			up.style.zIndex = String(FULL_SIZE.zIndex);
		}
	}
	return () => {
		for (const [up, had] of lifted) {
			up.style.zIndex = had;
		}
	};
};

// FULL SIZE: the picture over the whole of the browser's window, the way a
// video player's "full window" goes - the browser itself left as it is, not
// put in its own full screen (where getting out, turning a phone round, the
// address bar and the keys it takes over were all finicky). `rootRef` the
// box laid over the page (see FULL_SIZE), and Esc or the button to come out.
// (One of several games full size, and then it alone: Esc goes back to all of
// them - the last one opened.)
const opened: object[] = [];
export const useFullSize = (
	rootRef: RefObject<HTMLElement | null>,
	startBig = false,
) => {
	const [big, setBig] = useState(startBig);
	const open = () => {
		setBig(true);
	};
	const close = () => {
		setBig(false);
	};
	useEffect(() => {
		if (!big) {
			return;
		}
		const root = rootRef.current;
		const unlift = root ? liftOver(root) : undefined;
		const me = {};
		opened.push(me);
		const onKey = (event: KeyboardEvent) => {
			if (event.key === "Escape" && opened.at(-1) === me) {
				setBig(false);
				// (In a dialog: that stays.)
				if (root?.closest(".modal")) {
					event.stopPropagation();
				}
			}
		};
		// The page under it held still.
		const had = document.body.style.overflow;
		document.body.style.overflow = "hidden";
		window.addEventListener("keydown", onKey, true);
		return () => {
			opened.splice(opened.indexOf(me), 1);
			unlift?.();
			document.body.style.overflow = had;
			window.removeEventListener("keydown", onKey, true);
		};
	}, [big, rootRef]);
	return { big, open, close };
};

// (Whether what a picture is in, others with it, is full size.)
export const InFullSize = createContext(false);

// The box over the whole page, full size: the picture in the middle of it.
export const FULL_SIZE: CSSProperties = {
	position: "fixed",
	inset: 0,
	zIndex: 1070,
	background: "#000",
	display: "flex",
	alignItems: "center",
	justifyContent: "center",
};

// The picture's width full size, as big as the screen takes it: 16:9, or
// 4:3 where that would come out under NARROW_W wide (a phone held upright),
// as the picture itself goes - worked out from the screen, so turning a
// phone round switches it back.
export const useFullSizeWidth = (big: boolean): string | undefined => {
	const [, setTurns] = useState(0);
	useEffect(() => {
		if (!big) {
			return;
		}
		const onResize = () => {
			setTurns((n) => n + 1);
		};
		window.addEventListener("resize", onResize);
		return () => {
			window.removeEventListener("resize", onResize);
		};
	}, [big]);
	if (!big) {
		return undefined;
	}
	const narrow =
		Math.min(window.innerWidth, (window.innerHeight * 16) / 9) < NARROW_W;
	return `min(100vw, calc(100dvh * ${narrow ? "4 / 3" : "16 / 9"}))`;
};

const FullSizeIcon = ({ big }: { big: boolean }) => (
	<svg
		aria-hidden
		viewBox="0 0 16 16"
		width="12"
		height="12"
		fill="none"
		stroke="currentColor"
		strokeWidth="2"
		style={{ display: "block" }}
	>
		{big ? (
			<path d="M6 1v5H1M10 1v5h5M6 15v-5H1M10 15v-5h5" />
		) : (
			<path d="M1 6V1h5M15 6V1h-5M1 10v5h5M15 10v5h-5" />
		)}
	</svg>
);

export const FullSizeButton = ({
	big,
	label,
	open,
	close,
}: {
	big: boolean;
	// In words too.
	label?: string;
	open: () => void;
	close: () => void;
}) => (
	<button
		type="button"
		className="btn btn-sm btn-light-bordered"
		title={big ? "Exit full size" : "Full size"}
		aria-label={big ? "Exit full size" : "Full size"}
		onClick={big ? close : open}
		style={{
			alignSelf: "stretch",
			display: "flex",
			alignItems: "center",
			gap: 6,
		}}
	>
		<FullSizeIcon big={big} />
		{label}
	</button>
);
