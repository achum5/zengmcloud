import { useEffect, useState } from "react";
import DraftClass from "./DraftClass.tsx";
import useTitleBar from "../../hooks/useTitleBar.tsx";
import type { View } from "../../../common/types.ts";
import { MoreLinks } from "../../components/MoreLinks.tsx";
import { PlayerRecaps } from "../../components/PlayerRecaps.tsx";
import { useLocal } from "../../util/local.ts";

const PAGE_SIZE = 3;

const DraftScouting = ({
	collegeLevel,
	fantasyDraft,
	focusSeason,
	seasons,
}: View<"draftScouting">) => {
	const { challengeNoRatings, draftType, godMode, season } = useLocal([
		"challengeNoRatings",
		"draftType",
		"godMode",
		"season",
	]);

	const noDraft = draftType === "freeAgents";

	useTitleBar({ title: !noDraft ? "Draft Scouting" : "Upcoming Prospects" });

	// Opened on a class (draft_scouting/<season>): its page of classes.
	const focusIndex =
		focusSeason === undefined
			? -1
			: seasons.findIndex((info) => info.season === focusSeason);
	const focusPage = focusIndex < 0 ? 0 : Math.floor(focusIndex / PAGE_SIZE);
	const [page, setPage] = useState(focusPage);
	useEffect(() => {
		setPage(focusPage);
	}, [focusPage]);

	// Classes stack on a phone, so a class further down is scrolled to (below
	// the top bar), again as what's above it finishes loading, until you
	// scroll yourself.
	useEffect(() => {
		if (focusIndex < 0) {
			return;
		}
		const el = document.getElementById(`draft-class-${focusSeason}`);
		if (!el || el.getBoundingClientRect().top < window.innerHeight / 2) {
			return;
		}
		let stopped = false;
		const stop = () => {
			stopped = true;
		};
		const toClass = () => {
			if (!stopped) {
				const navBar = document.querySelector(".navbar");
				const offset = (navBar?.getBoundingClientRect().bottom ?? 0) + 8;
				window.scrollTo({
					top: window.scrollY + el.getBoundingClientRect().top - offset,
				});
			}
		};
		toClass();
		const timeouts = [200, 600, 1500].map((ms) => setTimeout(toClass, ms));
		window.addEventListener("wheel", stop, { passive: true });
		window.addEventListener("touchstart", stop, { passive: true });
		return () => {
			for (const timeout of timeouts) {
				clearTimeout(timeout);
			}
			window.removeEventListener("wheel", stop);
			window.removeEventListener("touchstart", stop);
		};
	}, [focusIndex, focusSeason]);

	if (seasons.length <= PAGE_SIZE && page !== 0) {
		setPage(0);
	}

	const pagination = seasons.length > PAGE_SIZE;
	const maxPage = Math.ceil(seasons.length / PAGE_SIZE) - 1;
	const enablePrevious = pagination && page > 0;
	const enableNext = pagination && page < maxPage;

	let seasonsToDisplay;
	if (pagination) {
		const indexStart = page * PAGE_SIZE;
		const indexEnd = indexStart + PAGE_SIZE;
		seasonsToDisplay = seasons.slice(indexStart, indexEnd);
	} else {
		seasonsToDisplay = seasons;
	}

	return (
		<>
			<MoreLinks type="draft" page="draft_scouting" draftType={draftType} />

			{/* With a college level, prospects are shown as they are now (Alex,
			    2026-12-04), their ovr projected to the draft beside it
			    (2026-12-08). */}
			<p>
				{collegeLevel
					? "The ratings shown are your scouts' estimates of the players' ratings now, with their projected ovr on draft day in parentheses."
					: `The ratings shown are your scouts' projections for what the players' ratings will be when they enter the ${!noDraft ? "draft" : "league"}. The further in the future, the more uncertainty there is in their estimates.`}
			</p>

			{/* Only the class one year out, filed under the current season. The
			    further-out classes on this page are still churning as scouting
			    improves, so a report written on one now would be about a player
			    who no longer exists. Removes itself once the class is written. */}
			<div className="mb-3">
				<PlayerRecaps
					season={season}
					filter="prospects"
					heading="Draft Prospect Reports (AI)"
				/>
			</div>

			{pagination ? (
				<div className="d-flex flex-row-reverse">
					<div className="btn-group">
						<button
							className="btn btn-light-bordered"
							disabled={!enablePrevious}
							onClick={() => {
								setPage((page) => page - 1);
							}}
						>
							Previous
						</button>
						<button
							className="btn btn-light-bordered"
							disabled={!enableNext}
							onClick={() => {
								setPage((page) => page + 1);
							}}
						>
							Next
						</button>
					</div>
				</div>
			) : null}

			<div className="row">
				{seasonsToDisplay.map((info, offset) => {
					return (
						<div
							key={info.season}
							className="col-md-4 col-sm-6"
							id={`draft-class-${info.season}`}
						>
							<DraftClass
								challengeNoRatings={challengeNoRatings}
								collegeLevel={collegeLevel}
								fantasyDraft={fantasyDraft}
								godMode={godMode}
								offset={offset}
								players={info.players}
								season={info.season}
							/>
						</div>
					);
				})}
			</div>
		</>
	);
};

export default DraftScouting;
