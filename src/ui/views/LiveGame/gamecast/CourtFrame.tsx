import {
	type ReactNode,
	useCallback,
	useEffect,
	useRef,
	useState,
} from "react";
import { ModalContainer } from "../../../components/Modal.tsx";
import {
	FULL_SIZE,
	FullSizeButton,
	useControlsUp,
	useFullSize,
	useFullSizeWidth,
} from "../../../components/pictureControls.tsx";

// EVERY 3D PICTURE AND ITS CONTROLS (see CourtControls) - a game's, a
// player's highlights, the Nightly Recap, a play on its own - laid over its
// top right the way a video player's are: out of sight until the picture is
// hovered or touched, and up while it is paused. The picture full size at a
// tap, the controls on it still (the gear's settings too, opened over it).

export const CourtFrame = ({
	court,
	controls,
	paused,
	fullSize,
	openOnTap,
	onBig,
	startBig,
	over,
	under,
}: {
	court: ReactNode;
	controls: ReactNode;
	// The controls kept up (paused, or not yet started).
	paused?: boolean;
	// Whether it can go full size (the 3D court: 16:9, or 4:3 on a phone).
	fullSize?: boolean;
	// A tap anywhere on the picture opens it full size (a headline's).
	openOnTap?: boolean;
	// Told when it goes full size and back.
	onBig?: (big: boolean) => void;
	// Full size from the first (gone on to from a picture that was).
	startBig?: boolean;
	// Laid over it full size.
	over?: ReactNode;
	// Under it on the page.
	under?: ReactNode;
}) => {
	const outerRef = useRef<HTMLDivElement | null>(null);
	const rootRef = useRef<HTMLDivElement | null>(null);
	const [root, setRoot] = useState<HTMLDivElement | null>(null);
	const onRoot = useCallback((el: HTMLDivElement | null) => {
		rootRef.current = el;
		setRoot(el);
	}, []);
	const { big, open, close } = useFullSize(rootRef, startBig);
	const width = useFullSizeWidth(big);
	const shown = useControlsUp(!!paused);
	const onBigRef = useRef(onBig);
	onBigRef.current = onBig;
	useEffect(() => {
		onBigRef.current?.(big);
	}, [big]);

	// Full size, the page under it keeps its place (the court's room kept).
	const [room, setRoom] = useState<number | undefined>();
	const openBig = () => {
		setRoom(outerRef.current?.offsetHeight);
		open();
	};
	return (
		<>
			<div
				ref={outerRef}
				className="gamecast-court"
				style={big && room !== undefined ? { height: room } : undefined}
			>
				<div ref={onRoot} style={big ? FULL_SIZE : undefined}>
					<div
						className={
							big
								? "gamecast-court-picture gamecast-court-big"
								: "gamecast-court-picture"
						}
						style={big ? { width } : undefined}
						onPointerMove={shown.wake}
						onPointerDown={shown.wake}
					>
						<ModalContainer.Provider value={big ? root : null}>
							{court}
							{big ? over : null}
							{fullSize && openOnTap && !big ? (
								<button
									type="button"
									className="gamecast-court-open"
									aria-label="Full size"
									title="Full size"
									onClick={openBig}
								/>
							) : null}
							<div
								{...shown.controls}
								className="gamecast-controls d-flex align-items-center gap-1"
								style={shown.hidden}
							>
								{controls}
								{fullSize ? (
									<FullSizeButton big={big} open={openBig} close={close} />
								) : null}
							</div>
						</ModalContainer.Provider>
					</div>
				</div>
			</div>
			{under}
		</>
	);
};
