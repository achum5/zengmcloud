import { forwardRef, useState, type MouseEvent } from "react";
import { ButtonGroup, Dropdown } from "react-bootstrap";
import { useLocal } from "../../util/local.ts";
import { safeLocalStorage } from "../../util/safeLocalStorage.ts";
import { toWorker } from "../../util/toWorker.ts";

// "Unready if a trade is made": this device's choice, kept on the device -
// whatever it had last (Alex, 12-21). Sent with every ready (see entryStands
// in worker/core/sync/draftReady.ts).
const UNREADY_ON_TRADE_KEY = "phaseReadyUnreadyOnTrade";

// Toggle for the people-icon extension: a plain button with no caret, so it
// reads as a single icon joined to the ready button.
const PeopleToggle = forwardRef<
	HTMLButtonElement,
	{ onClick?: (e: MouseEvent) => void; variant: string }
>(({ onClick, variant }, ref) => (
	<button
		ref={ref}
		type="button"
		className={`btn btn-${variant} btn-sm`}
		onClick={onClick}
		title="Ready-up status by team"
		aria-label="Ready-up status by team"
	>
		👥
	</button>
));

// Header ready-up control, shown while connected to a sync room during a gated
// stage (draft lottery, draft, re-sign period, free agency). Gated steps only
// advance once EVERY user team has readied up; the button shows room readiness
// (e.g. "2/3") and the menu offers ready-through targets so a stretch of picks
// or free-agency days can run on its own.
const PhaseReadyControl = () => {
	const { mpPhaseReady, mpOnlyWatches, mpSyncActive, liveGameInProgress } =
		useLocal([
			"mpPhaseReady",
			"mpOnlyWatches",
			"mpSyncActive",
			"liveGameInProgress",
		]);
	const [busy, setBusy] = useState(false);
	const [unreadyOnTrade, setUnreadyOnTrade] = useState(
		() => safeLocalStorage.getItem(UNREADY_ON_TRADE_KEY) === "1",
	);

	// Hide the ready-up while a live sim is playing here: the game result (and the
	// phase advance that surfaces this control) is written before the live
	// playback finishes, so showing it now would spoil the outcome (e.g. an
	// offseason ready-up popping up mid-way through Game 4 of the finals). It
	// reappears once the live sim is over (liveGameInProgress clears).
	if (!mpSyncActive || !mpPhaseReady || liveGameInProgress) {
		return null;
	}

	const s = mpPhaseReady;

	const setReady = async (
		untilStep: number | null,
		onTrade: boolean = unreadyOnTrade,
	) => {
		setBusy(true);
		try {
			await toWorker("main", "draftSetReady", {
				untilStep,
				unreadyOnTrade: onTrade,
			});
		} catch (error) {
			console.error(error);
		} finally {
			setBusy(false);
		}
	};

	const thruLabel =
		s.ready && s.myUntilStep !== undefined && s.myUntilStep > s.nextStep.number
			? (s.options.find((o) => o.step === s.myUntilStep)?.label ??
				(s.waypoints.find((w) => w.step === s.myUntilStep)?.label || ""))
			: "";

	const variant = mpOnlyWatches ? "secondary" : s.ready ? "success" : "danger";
	const teams = s.teams ?? [];

	return (
		<ButtonGroup className="mx-2 flex-shrink-0">
			<Dropdown as={ButtonGroup} align="end">
				{mpOnlyWatches ? (
					<Dropdown.Toggle variant={variant} size="sm">
						Ready {s.readyTeams}/{s.totalTeams}
					</Dropdown.Toggle>
				) : (
					<Dropdown.Toggle as={PeopleToggle} variant={variant} />
				)}
				<Dropdown.Menu>
					<Dropdown.Header>Ready-up status</Dropdown.Header>
					{/* (A big league's is longer than a phone.) */}
					<div style={{ maxHeight: "60vh", overflowY: "auto" }}>
						{teams.map((t) => (
							<Dropdown.ItemText
								key={t.tid}
								className="d-flex justify-content-between gap-3"
							>
								<span className="text-nowrap">{t.name}</span>
								<span
									className={`text-nowrap ${
										t.ready
											? "text-success"
											: t.onClock
												? "text-warning"
												: t.away
													? "text-body-secondary"
													: "text-danger"
									}`}
								>
									{t.ready
										? "✓ Ready"
										: t.onClock
											? "On the clock"
											: t.away
												? "Away"
												: t.takenBackByTrade
													? "Unreadied by trade"
													: "Not ready"}
								</span>
							</Dropdown.ItemText>
						))}
					</div>
				</Dropdown.Menu>
			</Dropdown>
			{mpOnlyWatches ? null : (
				<Dropdown as={ButtonGroup} align="end">
					<Dropdown.Toggle
						variant={variant}
						size="sm"
						disabled={busy}
						title={
							s.onClockUser
								? "A league-mate is on the clock"
								: "Advances once every team is ready"
						}
					>
						{s.ready ? "✓" : "Ready"} {s.readyTeams}/{s.totalTeams}
						{thruLabel ? (
							<span className="d-none d-lg-inline"> · {thruLabel}</span>
						) : null}
					</Dropdown.Toggle>
					<Dropdown.Menu>
						<Dropdown.Item
							onClick={() => setReady(s.nextStep.number)}
							disabled={busy}
							active={s.myUntilStep === s.nextStep.number}
						>
							{s.options.length > 0
								? `Ready for ${s.nextStep.label}`
								: `Ready: ${s.nextStep.label}`}
						</Dropdown.Item>
						{s.waypoints.map((w) => (
							<Dropdown.Item
								key={w.step}
								onClick={() => setReady(w.step)}
								disabled={busy}
								active={s.myUntilStep === w.step}
							>
								{w.label}
							</Dropdown.Item>
						))}
						{s.options.length > 0 ? (
							<>
								<Dropdown.Divider />
								<Dropdown.Header>Ready through…</Dropdown.Header>
								<div style={{ maxHeight: 240, overflowY: "auto" }}>
									{s.options.map((o) => (
										<Dropdown.Item
											key={o.step}
											onClick={() => setReady(o.step)}
											disabled={busy}
											active={s.myUntilStep === o.step}
										>
											{o.label}
										</Dropdown.Item>
									))}
								</div>
							</>
						) : null}
						{s.ready ? (
							<>
								<Dropdown.Divider />
								<Dropdown.Item onClick={() => setReady(null)} disabled={busy}>
									Not ready
								</Dropdown.Item>
							</>
						) : null}
						<Dropdown.Divider />
						<div
							className="form-check mx-3 mb-1 text-nowrap"
							title="Trades between CPU teams don't count"
						>
							<input
								className="form-check-input"
								type="checkbox"
								id="phase-ready-unready-on-trade"
								checked={unreadyOnTrade}
								disabled={busy}
								onChange={() => {
									const next = !unreadyOnTrade;
									setUnreadyOnTrade(next);
									safeLocalStorage.setItem(
										UNREADY_ON_TRADE_KEY,
										next ? "1" : "0",
									);
									// A ready already up takes the new choice.
									if (s.ready && s.myUntilStep !== undefined) {
										void setReady(s.myUntilStep, next);
									}
								}}
							/>
							<label
								className="form-check-label"
								htmlFor="phase-ready-unready-on-trade"
							>
								Unready if a trade is made
							</label>
						</div>
					</Dropdown.Menu>
				</Dropdown>
			)}
		</ButtonGroup>
	);
};

export default PhaseReadyControl;
