import { useCoarseRules } from "../../util/coarseLevel.ts";
import { Fragment, type ChangeEvent, useState, useEffect } from "react";
import { RATINGS } from "../../../common/constants.ts";
import { helpers } from "../../util/helpers.ts";
import { toWorker } from "../../util/toWorker.ts";
import { getCol } from "../../../common/getCol.ts";
import { bySport } from "../../../common/sportFunctions.ts";
import { useLocal } from "../../util/local.ts";
import {
	coarsenRating,
	proRatingsFrom,
	revealedThrough,
	seasonShownCoarse,
} from "../../../common/coarsenRating.ts";

const rows = bySport<
	{
		[key: string]: string[];
	}[][]
>({
	baseball: [
		[
			{ "Physical/Hitting": ["hgt", "spd", "hpw", "con", "eye"] },
			{ Defense: ["gnd", "fly", "thr", "cat"] },
			{ Pitching: ["ppw", "ctl", "mov", "endu"] },
		],
	],
	basketball: [
		[
			{ Physical: ["hgt", "stre", "spd", "jmp", "endu"] },
			{ Shooting: ["ins", "dnk", "ft", "fg", "tp"] },
			{ Skill: ["oiq", "diq", "drb", "pss", "reb"] },
		],
	],
	football: [
		[
			{ Physical: ["hgt", "stre", "spd", "endu"] },
			{ Passing: ["thv", "thp", "tha"] },
			{ "Rush/Rec": ["elu", "rtr", "hnd", "bsc"] },
		],
		[
			{ Blocking: ["pbk", "rbk"] },
			{ Defense: ["pcv", "tck", "prs", "rns"] },
			{ Kicking: ["kpw", "kac", "ppw", "pac"] },
		],
	],
	hockey: [
		[
			{ Physical: ["hgt", "stre", "spd", "endu"] },
			{ Offense: ["oiq", "pss", "wst", "sst", "stk"] },
			{ Defense: ["diq", "chk", "blk", "fcf", "glk"] },
		],
	],
});

const RatingsForm = ({
	handleChange,
	pos,
	ratingsRow,
	tid,
	history,
}: {
	handleChange: (
		type: string,
		field: string,
		event: ChangeEvent<HTMLInputElement>,
	) => void;
	pos: string;
	ratingsRow: any;
	// The player's team, for the coarse-ratings prospect exemption.
	tid?: number;
	// His history, for the seasons this device was shown exact while he was on
	// its own team (revealedThrough), his prospect seasons and his school ones.
	history?: Parameters<typeof revealedThrough>[0] & {
		draft: { year: number };
		school?: unknown;
	};
}) => {
	const { challengeNoRatings, godMode, hideRatingsOnesDigit } = useLocal([
		"challengeNoRatings",
		"godMode",
		"hideRatingsOnesDigit",
	]);

	const coarseRules = useCoarseRules();
	const [ovr, setOvr] = useState(ratingsRow.ovr);

	useEffect(() => {
		let mounted = true;
		(async () => {
			const boundedRatings = {
				...ratingsRow,
			};
			for (const key of RATINGS) {
				boundedRatings[key] = helpers.bound(boundedRatings[key], 0, 100);
			}

			const newOvr = await toWorker("main", "ovr", {
				ratings: boundedRatings,
				pos,
			});
			if (mounted) {
				setOvr(newOvr);
			}
		})();

		return () => {
			mounted = false;
		};
	}, [pos, ratingsRow]);

	const hideRatings = !godMode && challengeNoRatings;

	// Outside God Mode this screen is a viewer, not an editor - every input is
	// disabled - so it gets the same treatment as everywhere else the league
	// shows a rating. It already applied fuzz; it just never learned about the
	// coarse rounding, which made it the one page where the exact number was
	// still legible.
	// One player on his own, same as his player page (the same rule for the
	// row) - a retired career reads exact here because there is no other
	// player's column to disagree with.
	const coarse =
		!godMode &&
		seasonShownCoarse(
			!!hideRatingsOnesDigit,
			{
				tid,
				draftYear: history ? Number(history.draft.year) : undefined,
				proFrom: history ? proRatingsFrom(history) : undefined,
				revealed: history ? revealedThrough(history, coarseRules) : undefined,
			},
			ratingsRow.season,
			coarseRules,
			true,
		);

	const fuzzRating = (
		ratingsRow: any,
		rating: string,
		ratingOverride?: number,
	) => {
		if (hideRatings) {
			return "";
		}

		const raw = ratingOverride ?? ratingsRow[rating];

		const shown =
			godMode || rating === "hgt"
				? raw
				: Math.round(helpers.bound(raw + ratingsRow.fuzz, 0, 100));

		return coarse ? coarsenRating(shown) : shown;
	};

	return (
		<>
			{rows.map((row, i) => {
				return (
					<Fragment key={i}>
						<p>
							Overall:{" "}
							{Number.isNaN(ovr) ? (
								<span className="text-danger">error</span>
							) : (
								fuzzRating(ratingsRow, "ovr", ovr)
							)}
						</p>
						<div className="row">
							{row.map((block, j) => {
								return (
									<div key={j} className="col-4">
										{Object.entries(block).map(([title, ratings]) => {
											return (
												<Fragment key={title}>
													<h3>{title}</h3>
													{ratings.map((rating) => {
														return (
															<div key={rating} className="mb-3">
																<label
																	className="form-label"
																	htmlFor={`customize-player-rating-${rating}`}
																>
																	{getCol(`rating:${rating}`).desc}
																</label>
																<input
																	type="text"
																	className="form-control"
																	id={`customize-player-rating-${rating}`}
																	onChange={(event) => {
																		handleChange("rating", rating, event);
																	}}
																	value={fuzzRating(ratingsRow, rating)}
																	disabled={!godMode}
																/>
															</div>
														);
													})}
												</Fragment>
											);
										})}
									</div>
								);
							})}
						</div>
					</Fragment>
				);
			})}

			<div className="form-check mb-3">
				<input
					className="form-check-input"
					onChange={(event) => {
						handleChange("rating", "locked", event);
					}}
					type="checkbox"
					checked={!!ratingsRow.locked}
					disabled={!godMode}
					id="checkLockRatings"
				/>
				<label className="form-check-label" htmlFor="checkLockRatings">
					Lock ratings (ratings will not change as player ages)
				</label>
			</div>
		</>
	);
};

export default RatingsForm;
