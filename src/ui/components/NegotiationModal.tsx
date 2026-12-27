import { Modal } from "./Modal.tsx";
import clsx from "clsx";
import { OverlayTrigger, Tooltip } from "react-bootstrap";
import { helpers } from "../util/helpers.ts";
import { showNotification } from "../util/showNotification.ts";
import { toWorker } from "../util/toWorker.ts";
import { useLocal } from "../util/local.ts";
import { HelpPopover } from "../components/HelpPopover.tsx";
import { RatingsStatsPopover } from "../components/RatingsStatsPopover/index.tsx";
import { Mood } from "../components/Mood.tsx";
import { PlayerPicture } from "../components/PlayerPicture.tsx";
import { useRef, useState, type ComponentProps, type ReactNode } from "react";
import type api from "../../worker/api/index.ts";
import { showSignUndo } from "./NegotiateButtons.tsx";
import { hardCapForTid } from "../../common/getHardCap.ts";

type NegotiationModalProps = Exclude<
	Awaited<ReturnType<typeof api.main.getNegotiationProps>>,
	string
>;

const SignButton = ({
	p,
	amount,
	exp,
	disabledReason,
	onSuccess,
}: {
	p: { name: string; pid: number };
	amount: number;
	exp: number;
	disabledReason: string | undefined;
	onSuccess: () => void;
}) => {
	const button = (
		<button
			className={`btn ${disabledReason !== undefined ? "btn-secondary" : "btn-success"}`}
			disabled={disabledReason !== undefined}
			onClick={async () => {
				const response = await toWorker("main", "acceptContractNegotiation", {
					pid: p.pid,
					amount: Math.round(amount * 1000),
					exp,
				});
				if (typeof response === "string") {
					showNotification({
						type: "error",
						text: response,
					});
				} else {
					onSuccess();
					showSignUndo({
						name: p.name,
						undoKey: response,
					});
				}
			}}
		>
			Sign
			<span className="d-none d-sm-inline"> contract</span>
		</button>
	);

	if (disabledReason === undefined) {
		return button;
	}

	// CSS/HTML hacks!
	// position-fixed is for https://stackoverflow.com/a/75264190/786644 https://github.com/react-bootstrap/react-bootstrap/issues/6563 otherwise the scrollback flicker appears/disappears on desktop when the react-bootstrap Tooltip is shown. However this breaks if you scroll, but this page doesn't need to scroll.
	// Wrapper div around button is because otherwise there is no hover over the disabled button and no tooltip is shown.
	return (
		<OverlayTrigger
			overlay={<Tooltip className="position-fixed">{disabledReason}</Tooltip>}
		>
			<div>{button}</div>
		</OverlayTrigger>
	);
};

const widthStyle = { maxWidth: 575 };

// The player up top: picture, name, mood, ratings, what kind of deal it is,
// and the money on the right.
const HeaderLayout = ({
	challengeNoRatings,
	colors,
	jersey,
	tid,
	kind,
	moodSchool,
	p,
	right,
}: {
	challengeNoRatings: boolean;
	colors: [string, string, string];
	jersey?: string;
	tid?: number;
	kind: ReactNode;
	moodSchool?: { abbrev: string; signText?: string };
	p: {
		face?: ComponentProps<typeof PlayerPicture>["face"];
		imgURL?: string;
		watch?: number;
		age: number;
		mood?: ComponentProps<typeof Mood>["p"]["mood"];
		name: string;
		pid: number;
		ratings: { ovr: number; pot: number };
		tid: number;
	};
	right: ReactNode;
}) => (
	<div className="d-flex gap-2 mb-3" style={widthStyle}>
		<div
			style={{
				height: 90,
				width: 60,
				marginTop: p.imgURL ? 0 : -10,
			}}
			className="flex-shrink-0 d-flex justify-content-center align-items-center"
		>
			<PlayerPicture
				face={p.face}
				imgURL={p.imgURL}
				colors={colors}
				jersey={jersey}
				season={undefined}
				tid={tid}
				lazy
			/>
		</div>
		<div className="d-flex flex-column justify-content-end">
			<div className="d-flex flex-wrap gap-2">
				<h1 className="mb-0 text-nowrap">
					<a href={helpers.leagueUrl(["player", p.pid])}>{p.name}</a>
				</h1>
				<div className="d-flex align-items-center">
					<Mood defaultType="user" p={p} school={moodSchool} />
					<RatingsStatsPopover pid={p.pid} defaultWatch={p.watch} />
				</div>
			</div>
			<div>
				{p.age} years old
				{!challengeNoRatings
					? `; Overall: ${p.ratings.ovr}; Potential: ${p.ratings.pot}`
					: null}
			</div>
			<div>{kind}</div>
		</div>
		<div className="ms-auto d-none d-sm-flex flex-column justify-content-end align-items-end text-nowrap">
			{right}
		</div>
	</div>
);

const NegotiationHeader = ({
	capSpace,
	challengeNoRatings,
	payroll,
	p,
	resigning,
	salaryCap,
	salaryCapType,
	t,
}: Pick<
	NegotiationModalProps,
	| "capSpace"
	| "challengeNoRatings"
	| "payroll"
	| "p"
	| "resigning"
	| "salaryCap"
	| "salaryCapType"
	| "t"
>) => {
	const {
		gender,
		userTid,
		hardCapAmount,
		hardCapTids,
		hardCapUseLuxuryTax,
		luxuryPayroll,
	} = useLocal([
		"gender",
		"userTid",
		"hardCapAmount",
		"hardCapTids",
		"hardCapUseLuxuryTax",
		"luxuryPayroll",
	]);
	const hardCap = hardCapForTid(userTid, {
		hardCapAmount,
		hardCapTids,
		hardCapUseLuxuryTax,
		luxuryPayroll,
	});

	let message;
	if (salaryCapType === "soft") {
		if (resigning) {
			message = (
				<>
					You are allowed to go over the salary cap when re-signing players.{" "}
					<b>
						If you do not come to an agreement here, {p.name} will become a free
						agent.
					</b>{" "}
					{helpers.pronoun(gender, "He")} will then be able to sign with any
					team, and you won't be able to go over the salary cap to sign{" "}
					{helpers.pronoun(gender, "him")} unless{" "}
					{helpers.pronoun(gender, "he")}'s asking for a minimum contract.
				</>
			);
		} else {
			message =
				"You are not allowed to go over the salary cap to sign free agents, unless it's for a minimum contract.";
		}
	} else if (salaryCapType === "hard") {
		message =
			"You are not allowed to go over the salary cap to sign players, unless it's for a minimum contract.";
	}

	return (
		<HeaderLayout
			challengeNoRatings={challengeNoRatings}
			colors={t.colors}
			jersey={t.jersey}
			tid={t.tid}
			kind={
				<>
					{resigning ? "Re-signing" : "Free Agent"}
					{message ? (
						<HelpPopover className="ms-1">{message}</HelpPopover>
					) : null}
				</>
			}
			p={p}
			right={
				salaryCapType !== "none" ? (
					<>
						<div>Salary Cap: {helpers.formatCurrency(salaryCap, "M")}</div>
						{Number.isFinite(hardCap) ? (
							<div>Hard Cap: {helpers.formatCurrency(hardCap / 1000, "M")}</div>
						) : null}
						<div>Payroll: {helpers.formatCurrency(payroll, "M")}</div>
						<div>Cap Space: {helpers.formatCurrency(capSpace, "M")}</div>
					</>
				) : (
					<div>Payroll: {helpers.formatCurrency(payroll, "M")}</div>
				)
			}
		/>
	);
};

// One offer: the amount and its terms, and the button that makes it.
const OptionRow = ({
	button,
	highlight,
	text,
}: {
	button: ReactNode;
	highlight: boolean | undefined;
	text: ReactNode;
}) => (
	<div
		className={clsx("d-flex align-items-center list-group-item", {
			"list-group-item-success": highlight,
		})}
	>
		<div className="flex-grow-1">{text}</div>
		{button}
	</div>
);

const Negotiation = ({
	contractOptions,
	close,
	p,
}: Pick<NegotiationModalProps, "contractOptions" | "p"> & {
	close: () => void;
}) => {
	return (
		<>
			<div className="list-group" style={widthStyle}>
				{contractOptions.map((contract, i) => {
					return (
						<OptionRow
							key={i}
							highlight={contract.smallestAmount}
							text={
								<>
									<b>{helpers.formatCurrency(contract.amount, "M")}</b>/year for{" "}
									{contract.years} {helpers.plural("year", contract.years)}{" "}
									(through {contract.exp})
								</>
							}
							button={
								<SignButton
									p={p}
									amount={contract.amount}
									exp={contract.exp}
									disabledReason={contract.disabledReason}
									onSuccess={close}
								/>
							}
						/>
					);
				})}
			</div>
		</>
	);
};

// A college deal (the college level's Recruiting, Transfer Portal and Stay
// or Leave): NIL a year instead of a contract, each offer with his odds at
// it; the school's NIL where a team's cap is.
export type CollegeNegotiation = {
	p: ComponentProps<typeof HeaderLayout>["p"];
	colors: [string, string, string];
	school: { abbrev: string; signText?: string };
	kind: ReactNode;
	nil: { budget: number; committed: number };
	options: {
		amount: number;
		// After the amount: "/year for 1 year (through 2027), 64% odds he
		// comes back".
		text: ReactNode;
		highlight?: boolean;
		disabledReason?: string;
		label: string;
		onClick: () => Promise<boolean>;
	}[];
	// More about him, below the offers.
	children?: ReactNode;
};

const CollegeOptionButton = ({
	close,
	option,
}: {
	close: () => void;
	option: CollegeNegotiation["options"][number];
}) => {
	const disabled = option.disabledReason !== undefined;
	const button = (
		<button
			className={`btn ${disabled ? "btn-secondary" : "btn-success"}`}
			disabled={disabled}
			onClick={async () => {
				if (await option.onClick()) {
					close();
				}
			}}
		>
			{option.label}
		</button>
	);
	if (!disabled || option.disabledReason === "") {
		return button;
	}
	return (
		<OverlayTrigger
			overlay={
				<Tooltip className="position-fixed">{option.disabledReason}</Tooltip>
			}
		>
			<div>{button}</div>
		</OverlayTrigger>
	);
};

const CollegeDeal = ({
	close,
	college,
}: {
	close: () => void;
	college: CollegeNegotiation;
}) => {
	const { challengeNoRatings } = useLocal(["challengeNoRatings"]);
	const money = (amount: number) => helpers.formatCurrency(amount / 1000, "M");
	return (
		<>
			<HeaderLayout
				challengeNoRatings={challengeNoRatings}
				colors={college.colors}
				kind={college.kind}
				moodSchool={college.school}
				p={college.p}
				right={
					<>
						<div>NIL Budget: {money(college.nil.budget)}</div>
						<div>Committed: {money(college.nil.committed)}</div>
						<div>
							NIL Left: {money(college.nil.budget - college.nil.committed)}
						</div>
					</>
				}
			/>
			{college.options.length > 0 ? (
				<div className="list-group mb-3" style={widthStyle}>
					{college.options.map((option) => (
						<OptionRow
							key={option.amount}
							highlight={option.highlight}
							text={
								<>
									<b>{money(option.amount)}</b>
									{option.text}
								</>
							}
							button={<CollegeOptionButton close={close} option={option} />}
						/>
					))}
				</div>
			) : null}
			{college.children}
		</>
	);
};

export const NegotiationModal = ({
	close,
	college,
	loadId,
	negotiationProps,
	show,
}: {
	close: () => void;
	college?: CollegeNegotiation;
	loadId?: number;
	negotiationProps: NegotiationModalProps | undefined;
	show: boolean;
}) => {
	return (
		<Modal show={show} onHide={close}>
			<Modal.Body>
				<button
					type="button"
					className="btn-close"
					aria-label="Close"
					onClick={close}
					style={{
						position: "absolute",
						top: 16,
						right: 16,
					}}
				></button>
				{college ? (
					<CollegeDeal close={close} college={college} />
				) : negotiationProps ? (
					<>
						<NegotiationHeader {...negotiationProps} />
						<Negotiation {...negotiationProps} close={close} />
					</>
				) : null}
			</Modal.Body>
		</Modal>
	);
};

export const useNegotiationModal = () => {
	const [state, setState] = useState<
		| {
				status: "loaded";
				props: NegotiationModalProps;
				show: boolean;
				loadId: number;
		  }
		| {
				status: "init";
		  }
	>({
		status: "init",
	});

	const show = state.status === "loaded" && state.show;

	const loadingPid = useRef<number | undefined>(undefined);

	const props = {
		close: () => {
			if (show) {
				setState((state) => {
					if (state.status === "loaded") {
						return { ...state, show: false };
					}

					return state;
				});
			}
		},
		loadId: state.status === "loaded" ? state.loadId : undefined,
		negotiationProps: state.status === "loaded" ? state.props : undefined,
		show,
	};

	return {
		negotiate: async (pid: number) => {
			loadingPid.current = pid;

			const newProps = await toWorker("main", "getNegotiationProps", pid);

			if (loadingPid.current !== pid) {
				// Must have clicked another button
				return;
			}

			if (typeof newProps === "string") {
				showNotification({
					type: "error",
					text: newProps,
				});
			} else {
				setState((state) => ({
					status: "loaded",
					props: newProps,
					show: true,
					loadId: (state.status === "loaded" ? state.loadId : 0) + 1,
				}));
			}
		},
		props,
	};
};
