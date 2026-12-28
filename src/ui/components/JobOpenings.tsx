import { useState } from "react";
import type { Col, View } from "../../common/types.ts";
import { confirm } from "../util/confirm.tsx";
import { helpers } from "../util/helpers.ts";
import { realtimeUpdate } from "../util/realtimeUpdate.ts";
import { showNotification } from "../util/showNotification.ts";
import { toWorker } from "../util/toWorker.ts";
import { DataTable, type DataTableRow } from "./DataTable/index.tsx";
import { HelpPopover } from "./HelpPopover.tsx";
import { TeamLogoInline } from "./TeamLogoInline.tsx";

type Jobs = NonNullable<View<"newTeam">["jobs"]>;
type Job = Jobs["rows"][number];

const col = (title: string, extra?: Partial<Col>): Col => ({ title, ...extra });

const number: Partial<Col> = {
	sortSequence: ["desc", "asc"],
	sortType: "number",
};

const COLS = {
	school: col("School"),
	interest: col("Interest", {
		...number,
		desc: "The odds they hire you if you apply",
	}),
	action: col("", { noSearch: true, sortSequence: [] }),
	prestige: col("Prestige", number),
	record: col("Record", { ...number, desc: "Record this season" }),
	nil: col("NIL", { ...number, desc: "NIL budget next season" }),
	goal: col("Goal", {
		...number,
		desc: "Wins the athletic director will ask for next season",
	}),
	conf: col("Conf"),
};

const interestClass = (interest: number) =>
	interest >= 0.5 ? "text-success" : interest < 0.1 ? "text-danger" : undefined;

// The coaching carousel (worker core/collegeLevel/carousel.ts): the schools
// that would hire you today, and every other opening, to apply for.
export const JobOpenings = ({
	fired,
	jobs,
	mySchool,
}: {
	fired: boolean;
	jobs: Jobs;
	mySchool: string | undefined;
}) => {
	const [submitting, setSubmitting] = useState(false);

	const accept = async (job: Job) => {
		const proceed =
			fired ||
			mySchool === undefined ||
			(await confirm(`Leave ${mySchool} for ${job.region}?`, {
				okText: "Accept the job",
			}));
		if (!proceed) {
			return;
		}
		setSubmitting(true);
		const result = await toWorker("main", "collegeSchoolRecruitAction", {
			type: "coach",
			sid: job.sid,
		}).finally(() => {
			setSubmitting(false);
		});
		if (result.error) {
			showNotification({ type: "error", text: result.error });
			return;
		}
		realtimeUpdate(
			[],
			helpers.leagueUrl(["roster", `${job.abbrev}_${job.tid}`]),
		);
	};

	const apply = async (job: Job) => {
		setSubmitting(true);
		const result = await toWorker(
			"main",
			"collegeApplyForJob",
			job.sid,
		).finally(() => {
			setSubmitting(false);
		});
		if (result.error) {
			showNotification({ type: "error", text: result.error });
		}
	};

	const table = (name: string, rows: Job[], offers: boolean) => {
		const keys = [
			"school",
			...(offers ? [] : (["interest"] as const)),
			"action",
			"prestige",
			"record",
			"nil",
			"goal",
			"conf",
		] as const;
		const cells = (job: Job): Record<string, DataTableRow["data"][number]> => ({
			school: {
				value: (
					<div className="d-flex align-items-center gap-1">
						<TeamLogoInline imgURL={job.imgURL} includePlaceholderIfNoLogo />
						<a href={helpers.leagueUrl(["roster", `${job.abbrev}_${job.tid}`])}>
							{job.region}
						</a>
					</div>
				),
				sortValue: job.region,
				searchValue: `${job.region} ${job.name}`,
			},
			interest:
				job.interest === undefined
					? null
					: {
							value: (
								<span className={interestClass(job.interest)}>
									{Math.round(job.interest * 100)}%
								</span>
							),
							sortValue: job.interest,
							searchValue: Math.round(job.interest * 100),
						},
			action: {
				value: offers ? (
					<button
						type="button"
						className="btn btn-xs btn-success"
						disabled={submitting}
						onClick={() => void accept(job)}
					>
						Accept
					</button>
				) : (
					<button
						type="button"
						className={`btn btn-xs ${job.applied ? "btn-success" : "btn-light-bordered"}`}
						disabled={
							submitting ||
							(!job.applied && jobs.numApplied >= jobs.maxApplications)
						}
						title={
							job.applied
								? "Take your application back"
								: jobs.numApplied >= jobs.maxApplications
									? `You can apply for ${jobs.maxApplications} jobs`
									: undefined
						}
						onClick={() => void apply(job)}
					>
						{job.applied ? "Applied" : "Apply"}
					</button>
				),
				searchValue: undefined,
				sortValue: job.applied ? 1 : 0,
			},
			prestige: {
				value: (
					<span title={`${helpers.ordinal(job.prestigeRank)} in the country`}>
						{job.prestige}
					</span>
				),
				sortValue: job.prestige,
				searchValue: job.prestige,
			},
			record: {
				value: (
					<span title={job.roundsWonText || undefined}>
						{job.won}-{job.lost}
					</span>
				),
				sortValue: job.winp,
				searchValue: `${job.won}-${job.lost}`,
			},
			nil: {
				value: helpers.formatCurrency(job.nilBudget / 1000, "M"),
				sortValue: job.nilBudget,
				searchValue: job.nilBudget / 1000,
			},
			goal: {
				value: `${job.goal} wins`,
				sortValue: job.goal,
				searchValue: job.goal,
			},
			conf: job.conf,
		});
		return (
			<DataTable
				cols={keys.map((key) => COLS[key])}
				defaultSort={[keys.indexOf("prestige"), "desc"]}
				name={name}
				{...(offers ? { controls: "none" as const } : { pagination: true })}
				rows={rows.map((job) => {
					const data = cells(job);
					return { key: job.sid, data: keys.map((key) => data[key]!) };
				})}
			/>
		);
	};

	const offers = jobs.rows.filter((job) => job.offer);
	const openings = jobs.rows.filter((job) => !job.offer);

	return (
		<>
			{offers.length > 0 ? (
				<>
					<h2>Offers</h2>
					{table("JobOffers", offers, true)}
				</>
			) : null}
			{openings.length > 0 ? (
				<>
					<h2 className={offers.length > 0 ? "mt-3" : undefined}>
						Openings{" "}
						<span className="text-body-secondary fs-6">
							{jobs.numApplied} of {jobs.maxApplications} applied for
						</span>{" "}
						<HelpPopover title="Openings">
							Schools decide once the pro playoffs are over. Any offer you
							haven't accepted by then goes to someone else.
						</HelpPopover>
					</h2>
					{table("JobOpenings", openings, false)}
				</>
			) : null}
		</>
	);
};
