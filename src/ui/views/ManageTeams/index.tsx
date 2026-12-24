import {
	Fragment,
	useCallback,
	useReducer,
	useState,
	type SubmitEvent,
} from "react";
import useTitleBar from "../../hooks/useTitleBar.tsx";
import { helpers } from "../../util/helpers.ts";
import { showNotification } from "../../util/showNotification.ts";
import { toWorker } from "../../util/toWorker.ts";
import AddRemove from "./AddRemove.tsx";
import type { JerseySkinIds, View } from "../../../common/types.ts";
import {
	PHASE,
	PHASES_WHERE_TEAMS_CAN_BE_DISABLED,
} from "../../../common/constants.ts";
import TeamForm, { getNumTeamsByDid } from "./TeamForm.tsx";
import { useBlocker } from "../../hooks/useBlocker.ts";
import { useLocal } from "../../util/local.ts";
import { useRunsLeague } from "../../util/whoMay.ts";
import JerseySkins from "./JerseySkins.tsx";
import ImportTeamLooks from "./ImportTeamLooks.tsx";
import { setTeamFormValue } from "./teamFormValues.ts";
import { HomeCityInput, HomeCityList } from "./HomeCityInput.tsx";

export const nextSeasonWarning =
	"Because the regular season is already over, changes will not be fully applied until next season.";

// Schools: the season under way keeps its conferences.
export const collegeNextSeasonWarning =
	"Conference changes take effect next season.";

type State = {
	saving: boolean;
	teams: View<"manageTeams">["teams"];
};

export type Action =
	| {
			type: "startSaving";
	  }
	| {
			type: "doneSaving";
	  }
	| {
			type: "updateTeam";
			tid: number;
			field: string;
			value: string;
	  }
	| {
			type: "addTeam";
			team: State["teams"][number];
	  };

const reducer = (state: State, action: Action): State => {
	switch (action.type) {
		case "startSaving":
			return {
				...state,
				saving: true,
			};
		case "doneSaving":
			return {
				...state,
				saving: false,
			};
		case "updateTeam": {
			const newTeams = state.teams.slice();
			const index = newTeams.findIndex((t) => t.tid === action.tid);
			if (index < 0) {
				throw new Error(`No team found with tid ${action.tid}`);
			}

			// Copy, so the previous state is not mutated
			const t = { ...newTeams[index]! };
			newTeams[index] = t;

			if (action.field.startsWith("colors")) {
				t.colors = setTeamFormValue(t, action.field, action.value).colors;
			} else if (action.field === "did") {
				t[action.field] = Number.parseInt(action.value);
			} else if (action.field === "disabled") {
				t[action.field] = action.value === "1";
			} else {
				// @ts-expect-error
				t[action.field] = action.value;
			}
			return {
				...state,
				teams: newTeams,
			};
		}
		case "addTeam":
			return {
				...state,
				teams: [...state.teams, action.team],
			};
	}
};

const getUniqueAbbrevsErrorMessage = (teams: { abbrev: string }[]) => {
	const grouped = Map.groupBy(teams, (t) => t.abbrev);

	const duplicateInfos = [];

	for (const [abbrev, teams] of grouped) {
		const count = teams.length;
		if (count > 1) {
			duplicateInfos.push({
				abbrev,
				count,
			});
		}
	}

	if (duplicateInfos.length === 0) {
		return;
	}

	if (duplicateInfos.length === 1) {
		const { abbrev, count } = duplicateInfos[0]!;
		return (
			<>
				{count} teams have the same abbrev <b>{abbrev}</b> which can cause
				problems in the UI.
			</>
		);
	}

	return (
		<>
			Some teams have the same abbrev (
			{duplicateInfos.map(({ abbrev, count }, i) => (
				<Fragment key={abbrev}>
					{i > 0 ? ", " : null}
					<b>{abbrev}:</b> {count}
				</Fragment>
			))}
			) which can cause problems in the UI.
		</>
	);
};

const ManageTeams = (props: View<"manageTeams">) => {
	const { godMode, phase } = useLocal(["godMode", "phase"]);
	const runsLeague = useRunsLeague();
	const college = props.college;

	const [state, dispatchUnwrapped] = useReducer(reducer, {
		saving: false,
		teams: props.teams,
	});

	const { setDirty } = useBlocker();

	// Teams' 3D jersey pictures, saved as they're changed rather than with
	// the rest of the form.
	const [skins, setSkins] = useState(
		() =>
			new Map(
				props.teams.map((t) => [
					t.tid,
					"jerseySkins" in t ? t.jerseySkins : undefined,
				]),
			),
	);
	const [skinsTid, setSkinsTid] = useState<number>();
	const skinsTeam =
		skinsTid === undefined
			? undefined
			: state.teams.find((t) => t.tid === skinsTid);

	const dispatch: typeof dispatchUnwrapped = useCallback(
		(action) => {
			setDirty(action.type !== "doneSaving");
			dispatchUnwrapped(action);
		},
		[setDirty],
	);

	const handleInputChange =
		(tid: number) => (field: string, event: { target: { value: string } }) => {
			const value = event.target.value;

			dispatch({ type: "updateTeam", tid, field, value });
		};

	const handleSubmit = async (e: SubmitEvent) => {
		e.preventDefault();
		dispatch({ type: "startSaving" });

		try {
			let text;
			if (college) {
				await toWorker("main", "updateSchoolInfo", {
					schools: state.teams.map((t) => ({
						tid: t.tid,
						region: t.region,
						name: t.name,
						abbrev: t.abbrev,
						imgURL: t.imgURL,
						imgURLSmall: t.imgURLSmall,
						colors: t.colors,
						pop: t.pop,
						stadiumCapacity: t.stadiumCapacity,
						prestige: "prestige" in t ? t.prestige : undefined,
						did: t.did,
					})),
				});
				text = "Saved school info.";
				if (props.confChangesNextSeason) {
					text += `<br /><br />${collegeNextSeasonWarning}`;
				}
			} else {
				await toWorker("main", "updateTeamInfo", {
					teams: state.teams,
					from: "manageTeams",
				});

				text = "Saved team info.";

				if (phase >= PHASE.PLAYOFFS) {
					text += `<br /><br />${nextSeasonWarning}`;
				}
			}

			showNotification({
				type: "success",
				text,
			});
		} catch (error) {
			showNotification({
				type: "error",
				text: error.message,
				persistent: true,
			});
		}

		dispatch({ type: "doneSaving" });
	};

	useTitleBar({ title: college ? "Manage Schools" : "Manage Teams" });

	if (props.autoRelocate) {
		return (
			<p>
				You cannot edit teams while a{" "}
				<a href={helpers.leagueUrl(["auto_relocate"])}>team relocation vote</a>{" "}
				is pending.
			</p>
		);
	}

	const disableStatus =
		!godMode || !PHASES_WHERE_TEAMS_CAN_BE_DISABLED.has(phase);

	const { saving, teams } = state;

	const uniqueAbbrevsErrorMessage = getUniqueAbbrevsErrorMessage(teams);

	const numTeamsByDid = getNumTeamsByDid(
		teams.filter((t) => !t.disabled).map((t) => t.did),
	);

	return (
		<>
			{college ? null : __SPORT === "basketball" ? (
				<div className="d-flex gap-2 mb-3">
					<a
						className="btn btn-light-bordered"
						href={helpers.leagueUrl(["court_decals"])}
					>
						Court decals
					</a>
					<a
						className="btn btn-light-bordered"
						href={helpers.leagueUrl(["score_bug"])}
					>
						Score bug
					</a>
					<ImportTeamLooks
						teams={props.teams}
						onSkins={(tid, ids) => {
							setSkins((old) =>
								new Map(old).set(tid, { ...old.get(tid), ...ids }),
							);
						}}
					/>
				</div>
			) : __SPORT === "football" ? (
				<div className="d-flex gap-2 mb-3">
					<a
						className="btn btn-light-bordered"
						href={helpers.leagueUrl(["court_decals"])}
					>
						Field decals
					</a>
					<a
						className="btn btn-light-bordered"
						href={helpers.leagueUrl(["score_bug"])}
					>
						Score bug
					</a>
					<ImportTeamLooks teams={props.teams} onSkins={() => {}} />
				</div>
			) : null}
			{!godMode ? (
				<div>
					<span className="alert alert-warning d-inline-block">
						{college ? (
							<>
								Enable <a href={helpers.leagueUrl(["god_mode"])}>God Mode</a> to
								edit prestige, population and arena capacity.
							</>
						) : (
							<>
								Enable <a href={helpers.leagueUrl(["god_mode"])}>God Mode</a> to
								access additional features, such as creating new teams and
								activating/inactivating existing teams.
							</>
						)}
					</span>
				</div>
			) : null}

			{godMode && !college ? (
				<>
					<AddRemove dispatch={dispatch} phase={phase} saving={saving} />
					<h2 className="mt-sm-3">Edit Teams</h2>
				</>
			) : null}

			{college ? (
				props.confChangesNextSeason ? (
					<div>
						<span className="alert alert-warning d-inline-block">
							{collegeNextSeasonWarning}
						</span>
					</div>
				) : null
			) : phase >= PHASE.PLAYOFFS ? (
				<div>
					<span className="alert alert-warning d-inline-block">
						{nextSeasonWarning}
					</span>
				</div>
			) : null}

			<div className="row gx-2 d-none d-lg-flex fw-bold mb-2">
				<div className="col-lg-2">
					<br />
					Region
				</div>
				<div className="col-lg-1">
					<br />
					Name
				</div>
				<div className="col-lg-1">
					<br />
					Abbrev
				</div>
				<div className="col-lg-1">
					<br />
					{college ? "Conference" : "Division"}
				</div>
				<div className="col-lg-1">
					Population
					<br />
					(millions)
				</div>
				<div className="col-lg-1">
					{college ? "Arena" : "Stadium"}
					<br />
					Capacity
				</div>
				<div className="col-lg-1">
					<br />
					Logo URL
				</div>
				<div className="col-lg-1">
					<br />
					Small Logo
				</div>
				<div className="col-lg-2">
					<br />
					{college ? "Colors" : "Jersey"}
				</div>
				<div className="col-lg-1">
					<br />
					{college ? "Prestige" : "Status"}
				</div>
			</div>

			<form onSubmit={handleSubmit}>
				{__SPORT === "basketball" && !college ? <HomeCityList /> : null}
				<div className="row gx-2">
					{teams.map((t) => (
						<Fragment key={t.tid}>
							<TeamForm
								classNamesCol={[
									"col-6 col-lg-2",
									"col-6 col-lg-1",
									"col-6 col-lg-1",
									"col-6 col-lg-1",
									"col-6 col-lg-1",
									"col-6 col-lg-1",
									"col-6 col-lg-1",
									"col-6 col-lg-1",
									"col-6 col-lg-2",
									"col-6 col-lg-1",
									"d-none",
								]}
								classNameLabel="d-lg-none"
								confs={props.confs}
								divs={props.divs}
								handleInputChange={handleInputChange(t.tid)}
								disablePop={!godMode}
								disableStatus={disableStatus}
								disableStadiumCapacity={!godMode}
								moveButton={!college}
								numTeamsByDid={numTeamsByDid}
								t={t}
								college={college}
							/>
							{college ? null : __SPORT === "basketball" ? (
								<div className="col-12 mb-1 d-flex flex-wrap gap-2">
									<a
										className="btn btn-sm btn-light-bordered"
										href={helpers.leagueUrl(["edit_team_court", t.tid])}
									>
										Customize court
									</a>
									<a
										className="btn btn-sm btn-light-bordered"
										href={helpers.leagueUrl(["edit_team_uniform", t.tid])}
									>
										Customize jersey
									</a>
									<a
										className="btn btn-sm btn-light-bordered"
										href={helpers.leagueUrl(["edit_team_gear", t.tid])}
									>
										Team gear
									</a>
									<button
										type="button"
										className="btn btn-sm btn-light-bordered"
										onClick={() => {
											setSkinsTid(t.tid);
										}}
									>
										3D jerseys
									</button>
									<a
										className="btn btn-sm btn-light-bordered"
										href={helpers.leagueUrl(["score_bug", t.tid])}
									>
										Score bug
									</a>
									<HomeCityInput
										region={t.region}
										value={t.homeCity ?? ""}
										onChange={(value) => {
											dispatch({
												type: "updateTeam",
												tid: t.tid,
												field: "homeCity",
												value,
											});
										}}
									/>
								</div>
							) : null}
							{__SPORT === "football" ? (
								<div className="col-12 mb-1 d-flex flex-wrap gap-2">
									<a
										className="btn btn-sm btn-light-bordered"
										href={helpers.leagueUrl(["edit_team_stadium", t.tid])}
									>
										Customize stadium & uniform
									</a>
									<button
										type="button"
										className="btn btn-sm btn-light-bordered"
										onClick={() => {
											setSkinsTid(t.tid);
										}}
									>
										3D jerseys
									</button>
									<a
										className="btn btn-sm btn-light-bordered"
										href={helpers.leagueUrl(["score_bug", t.tid])}
									>
										Score bug
									</a>
								</div>
							) : null}
							<div className="col-12 d-lg-none" style={{ marginTop: -12 }}>
								<hr className="my-hr" />
							</div>
						</Fragment>
					))}
				</div>
				<div className="text-center">
					{uniqueAbbrevsErrorMessage ? (
						<div className="alert alert-danger d-inline-block">
							<b>Warning:</b> {uniqueAbbrevsErrorMessage}
						</div>
					) : null}
					<div>
						<button
							type="submit"
							className="btn btn-primary"
							disabled={saving || !runsLeague}
						>
							{college ? "Update School Info" : "Update Team Info"}
						</button>
					</div>
				</div>
			</form>
			{skinsTeam ? (
				<JerseySkins
					t={skinsTeam}
					ids={skins.get(skinsTeam.tid)}
					onChange={(ids: JerseySkinIds) => {
						setSkins((old) => new Map(old).set(skinsTeam.tid, ids));
					}}
					onHide={() => {
						setSkinsTid(undefined);
					}}
				/>
			) : null}
		</>
	);
};

export default ManageTeams;
