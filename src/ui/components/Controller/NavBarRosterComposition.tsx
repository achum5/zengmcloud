import { useEffect, useEffectEvent, useRef, useState } from "react";
import { Nav } from "react-bootstrap";
import { PHASE } from "../../../common/constants.ts";
import type {
	RosterComposition as RosterCompositionType,
	UpdateEvent,
} from "../../../common/types.ts";
import { useLocal } from "../../util/local.ts";
import { safeLocalStorage } from "../../util/safeLocalStorage.ts";
import { subscribeToUpdateEvents } from "../../util/updateEventListeners.ts";
import { schoolTid } from "../../../common/college.ts";
import { useLocal } from "../../util/local.ts";
import { useLevelSide } from "./LevelSwitch.tsx";
import { toWorker } from "../../util/toWorker.ts";
import {
	getRankKeyTitle,
	RosterCompositionBody,
	RosterCompositionTitle,
} from "../RosterComposition.tsx";
import { ResponsivePopover } from "../ResponsivePopover.tsx";
import { useUserTeamRatingsSwitch } from "../../util/coarseLevel.ts";

// Coarse Ratings with "Your team exempt": flips this device's own team between
// exact ratings and the tens digit, say for a screenshot to share.
const ExactRatingsSwitch = () => {
	const { shown, exact } = useUserTeamRatingsSwitch();
	if (!shown) {
		return null;
	}
	return (
		<div
			className="form-check form-switch mt-2 mb-0"
			title="Your team's ratings in full, on this device only"
		>
			<input
				className="form-check-input"
				type="checkbox"
				id="roster-composition-exact-ratings"
				checked={exact}
				onChange={() => {
					void toWorker("main", "setUserTeamCoarse", exact);
				}}
			/>
			<label
				className="form-check-label"
				htmlFor="roster-composition-exact-ratings"
			>
				Exact ratings
			</label>
		</div>
	);
};

// Anything that can change any team's players, their ratings or injuries, or which team is the user's. Like on the Roster and Depth Chart pages.
const RELOAD_EVENTS = new Set<UpdateEvent>([
	"firstRun",
	"gameAttributes",
	"gameSim",
	"newPhase",
	"playerMovement",
	"team",
]);

const DISCOVERED_KEY = "rosterCompositionDiscovered";

// Until the button has been clicked once, there's a dot on it so people notice it. Only from the draft through free agency, because that's when people make a lot of roster decisions, and so new users don't see it immediately.
const useDiscoveryDot = () => {
	const { phase } = useLocal(["phase"]);
	const [discovered, setDiscovered] = useState(
		() => safeLocalStorage.getItem(DISCOVERED_KEY) !== null,
	);

	const markDiscovered = () => {
		if (!discovered) {
			safeLocalStorage.setItem(DISCOVERED_KEY, "1");
			setDiscovered(true);
		}
	};

	return { showDot: !discovered && phase >= PHASE.DRAFT, markDiscovered };
};

const NewFeatureDot = () => {
	return (
		<span
			className="position-absolute top-0 start-100 translate-middle bg-danger rounded-circle"
			style={{ width: 8, height: 8 }}
			aria-hidden="true"
		/>
	);
};

// The user's roster composition, available from anywhere. Only loaded while open, since it's expensive to compute. It can stay open while playing, especially when pinned, so it's reloaded after updates then.
export const NavBarRosterComposition = () => {
	// On the college side, the school this device coaches or follows, among the schools
	const collegeSide = useLevelSide() === "college";
	const { schoolSid } = useLocal(["schoolSid"]);
	const tid =
		collegeSide && schoolSid !== undefined ? schoolTid(schoolSid) : undefined;

	const [rosterComposition, setRosterComposition] = useState<
		RosterCompositionType | undefined
	>();
	const [open, setOpen] = useState(false);
	const { showDot, markDiscovered } = useDiscoveryDot();

	// Position (or rating in basketball) whose details are shown instead of the list
	const [selectedKey, setSelectedKey] = useState<string | undefined>();

	// Incremented by each load, so if loads overlap, an older one finishing last doesn't replace newer data
	const loadCount = useRef(0);
	const loadData = async () => {
		loadCount.current += 1;
		const thisLoad = loadCount.current;
		const newRosterComposition = await toWorker(
			"main",
			"getRosterComposition",
			tid,
		);
		if (thisLoad === loadCount.current) {
			setRosterComposition(newRosterComposition);
		}
	};

	// Called before opening, so it opens with the data already loaded
	const onOpen = async () => {
		markDiscovered();
		await loadData();
		setSelectedKey(undefined);
		setOpen(true);
	};

	const onUpdateEvents = useEffectEvent((updateEvents: UpdateEvent[]) => {
		if (updateEvents.some((updateEvent) => RELOAD_EVENTS.has(updateEvent))) {
			void loadData();
		}
	});

	useEffect(() => {
		if (!open) {
			return;
		}
		return subscribeToUpdateEvents(onUpdateEvents);
	}, [open]);

	// rosterComposition is only undefined if the user's team doesn't exist
	let body = null;
	if (rosterComposition) {
		body = (
			<>
				<RosterCompositionBody
					rosterComposition={rosterComposition}
					selectedKey={selectedKey}
					onSelect={setSelectedKey}
				/>
				<ExactRatingsSwitch />
			</>
		);
	}

	const title =
		selectedKey === undefined ? (
			<RosterCompositionTitle />
		) : (
			getRankKeyTitle(selectedKey)
		);

	if (collegeSide && tid === undefined) {
		return null;
	}

	return (
		<Nav navbar>
			<Nav.Item>
				<ResponsivePopover
					modalHeader={title}
					modalBody={body}
					onHide={() => {
						setOpen(false);
					}}
					pinnable
					placement="bottom"
					popoverContent={body}
					popoverMaxWidth="none"
					popoverTitle={title}
					renderTarget={({ onClick }) => (
						<button
							type="button"
							className="nav-link px-2"
							title="Roster composition"
							aria-label="Roster composition"
							onClick={onClick}
						>
							<span className="position-relative d-inline-block">
								<span className="glyphicon glyphicon-th-list" />
								{showDot ? <NewFeatureDot /> : null}
							</span>
						</button>
					)}
					toggle={onOpen}
				/>
			</Nav.Item>
		</Nav>
	);
};
