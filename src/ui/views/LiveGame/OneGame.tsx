import {
	Suspense,
	useCallback,
	useEffect,
	useLayoutEffect,
	useRef,
	useState,
	type ReactNode,
} from "react";
import { PictureSpace } from "../../components/pictureControls.tsx";
import { Watchers } from "../../components/Watchers.tsx";
import { useOnScreen } from "../../util/gamesOnScreen.ts";
import { CourtControls } from "./CourtControls.tsx";
import { OwnPicture } from "./court3d/bugScale.ts";
import { CourtFrame } from "./gamecast/CourtFrame.tsx";
import { Picture, useFeed } from "./SideGames.tsx";

// ONE LIVE GAME IN A WINDOW ON SOME OTHER PAGE (the Sportsbook's: see
// components/Sportsbook/BookPicture.tsx), where the league's clock has it.
// Like those beside the big one on today's page (SideGames.tsx) it isn't
// joined: whatever this device is watching elsewhere, it goes on with.

export const OneGame = ({
	gid,
	lead,
	onGone,
}: {
	gid: number;
	// Before its controls.
	lead?: ReactNode;
	// It can't be shown here.
	onGone: () => void;
}) => {
	const onGoneRef = useRef(onGone);
	useEffect(() => {
		onGoneRef.current = onGone;
	}, [onGone]);
	const gone = useCallback(() => {
		onGoneRef.current();
	}, []);
	const feed = useFeed(gid, gone);
	const [live, setLive] = useState(false);
	useOnScreen(live ? gid : undefined);

	// (Its score bug big enough to read, however small it is.)
	const ref = useRef<HTMLDivElement | null>(null);
	const [width, setWidth] = useState<number | undefined>();
	useLayoutEffect(() => {
		const el = ref.current!;
		const measure = () => {
			setWidth(el.clientWidth);
		};
		measure();
		const sized = new ResizeObserver(measure);
		sized.observe(el);
		return () => {
			sized.disconnect();
		};
	}, []);

	return (
		<CourtFrame
			fullSize
			paused={!live}
			controls={<CourtControls lead={lead} menu={{ fixedSpeed: true }} />}
			court={
				<div ref={ref} className="live-one">
					<PictureSpace flush />
					{feed ? (
						<div className="live-one-court">
							<Suspense fallback={null}>
								<OwnPicture.Provider value={width}>
									<Picture
										feed={feed}
										held={false}
										live={live}
										onFail={gone}
										onLive={setLive}
										quiet={false}
									/>
								</OwnPicture.Provider>
							</Suspense>
						</div>
					) : null}
					{live ? (
						<Watchers className="watchers-over" gid={gid} />
					) : (
						<div className="live-side-coming">
							<span
								className="spinner-border spinner-border-sm"
								role="status"
								aria-label="Loading"
							/>
						</div>
					)}
				</div>
			}
		/>
	);
};

export default OneGame;
