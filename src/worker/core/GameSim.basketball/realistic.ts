import { truncGauss, uniform } from "../../../common/random.ts";
import g from "../../util/g.ts";
import type { FgaType, FgMissType } from "./PlayByPlayLogger.ts";
import {
	foundInTime,
	kickOutThree,
	OWN_MISS,
	secondChance,
	shotsOffTheGlass,
	threwItHimself,
	type MissedFrom,
	type SecondChance,
} from "./secondChance.ts";
import { assistedOdds, blockedOdds, pastTheBlock } from "./shotOdds.ts";
import { getSituation, lateShot, type Situation } from "./situation.ts";
import GameSim, {
	TIP_IN_ONLY_LIMIT,
	type ClockFactor,
	type PlayerGameSim,
	type PossessionOutcome,
	type ShotType,
} from "./index.ts";

// THE REALISTIC ENGINE (league setting gameSimEngine): the original one
// (index.ts), with what happens on the floor decided the way it does in the
// NBA - fast breaks, own boards put back up, what the score and the clock are
// worth late, who blocks and who sets up which shot. The players, their ratings
// and everything around the decisions (rotations, fatigue, fouls, box score)
// are the original's, so a change to those goes there, and a change to what
// teams do goes here.

// FROM THE BALL WON TO THE SHOT, by how it was won. Live - a defensive rebound,
// a steal kept in play - it is run back at the defense some of the time, and
// the shot goes up within seconds (`mean`, `sd` [seconds], from when it was
// won). How often goes by the shot he is going to get (`share`): a break ends
// at the rim or with an open three, seldom posted up or pulling up. Otherwise
// it is brought up and played in the half court: SET_MEAN is how long that
// lasts once it is over half court - long enough that a game has as many
// possessions as it would if nobody ever ran.
//
// Fit to the NBA's: a shot inside six seconds on 33% of possessions off a
// defensive rebound and 63% off a steal, 46% of those at the rim, 40% threes
// (2024-25 play-by-play); a median 9.3, 5.4 and 14.7 s to the shot off a
// defensive rebound, a steal and a basket (2015-16 tracking).
const BREAKS = {
	drb: {
		share: { atRim: 0.72, lowPost: 0.24, midRange: 0.12, threePointer: 0.42 },
		mean: 5,
		sd: 2,
	},
	stl: {
		share: { atRim: 0.95, lowPost: 0.5, midRange: 0.25, threePointer: 0.78 },
		mean: 3.8,
		sd: 2,
	},
};
const BREAK_SOONEST = 1.2; // [seconds]
const SET_MEAN = 8.4; // [seconds]
const BRING_UP_MEAN = 4; // [seconds]
const FRONTCOURT_MEAN = 6.25; // [seconds] - possessions that start there
const AFTER_TIMEOUT_MEAN = 9.6; // [seconds] - the same, after a timeout
// (No set is over in under 2 seconds, so they last this much longer than their
// mean, near enough.)
const SET_OVER = 0.6; // [seconds]

// Straight back up with an own board (secondChance.ts): a tip, or gathered.
const BACK_UP = {
	tip: { make: 0.52, missAndFoul: 0.062, andOne: 0.035, blocked: 0.27 },
	gather: { make: 0.57, missAndFoul: 0.42, andOne: 0.11, blocked: 1.5 },
};

// When the ball is lost, and when the defense fouls (no shot in it), as parts of
// the time the shot would have taken. The NBA's, 2022-24: 8.2 s in off a
// defensive rebound and 15.2 off a basket (shots 9.5 and 16.5), fouls 6.1 and
// 12.6; after an own board 1.7 s in (shots 4.8).
const LOST_AT = [0.7, 1.1] as const;
const FOULED_AT = { set: [0.3, 1.05], again: [0, 0.8] } as const;

// How far the best passer on the floor stands above the rest of them in
// assists. (Shots he makes for himself are nobody else's assist, so less than
// the 10 it was when every shot was as likely to be passed.)
const PASSER_POWER = 8.7;

// Too many players shooting 3s at the high end - scale 0.55-1.0 to 0.55-0.85
const scaleHighThree = (rating: number) =>
	rating > 0.55 ? 0.55 + (rating - 0.55) * (0.3 / 0.45) : rating;

type PickedShot = "threePointer" | "midRange" | "atRim" | "lowPost";

const missedFrom = (type: ShotType): MissedFrom =>
	type === "ft"
		? "ft"
		: type === "threePointer"
			? "three"
			: type === "midRange"
				? "mid"
				: type === "lowPost"
					? "post"
					: "rim";

// A shot settled as the ball is won: a fast break (no `dt`: the ball won live
// but not run back), or an own board played on. Whoever set it up, if known.
type Quick = {
	shooter: PlayerGameSim;
	type: PickedShot;
	dt: number | undefined;
	passer?: PlayerGameSim;
};

class RealisticGameSim extends GameSim {
	// What the score, the clock and the ball are worth: everything a team does
	// with the end of a period in mind asks it (see situation.ts).
	situation: Situation;

	// What each man on the floor gets off his own team's misses, as a part of
	// its shots: his other shots are that much fewer (see pickShooter).
	// (Worked out while the game is being set up, so no value here: it would
	// wipe that.)
	declare offTheGlass: [number[], number[]];

	// Where the last shot rebounded by the offense was taken from
	lastOrbFrom: MissedFrom | undefined;

	constructor(options: ConstructorParameters<typeof GameSim>[0]) {
		super(options);
		this.situation = getSituation({
			shotClock: this.shotClock,
			threePointers: g.get("threePointers"),
			twoFactor: g.get("twoPointAccuracyFactor"),
			threeFactor: g.get("threePointAccuracyFactor"),
			ftp: Math.min(0.95, 0.45 + 0.33 * g.get("ftAccuracyFactor")),
		});
	}

	// Real coaches leave their best in longer
	override garbageTimeSettings() {
		return {
			sdPerSqrtTime: 2.8 * Math.sqrt(this.paceFactor),
			sdNoTime: 3.5,
			zStart: 2.25,
			zFull: 5.2,
		};
	}

	override homeCourtAdvantage(homeCourtFactor: number) {
		super.homeCourtAdvantage(homeCourtFactor);

		// What the starters bring to synergy was worked out before this, and goes
		// by the ratings this changed.
		this.synergySkillsCache = new WeakMap();
	}

	// How the last one ended says nothing about the first possession of this one
	override startPeriod() {
		super.startPeriod();
		this.prevPossessionOutcome = undefined;
	}

	override updateSynergy() {
		const offTheGlass = (t: 0 | 1) =>
			shotsOffTheGlass(
				this.ratingArray("rebounding", t, 5, []),
				this.playersOnCourt[t].map(
					(p) =>
						p.compositeRating.shootingAtRim +
						(this.college[t]?.atRimShift ?? 0),
				),
			);
		this.offTheGlass = [offTheGlass(0), offTheGlass(1)];

		super.updateSynergy();
	}

	// Where the team with the ball stands, when the horn is what ends it: how far
	// ahead it is, whether this is the last period, and what that is worth.
	readSituation() {
		if (this.elamActive) {
			return;
		}

		const last = this.team[this.o].stat.ptsQtrs.length >= this.numPeriods;
		if (last && this.elam && !g.get("elamOvertime")) {
			return;
		}

		return {
			situation: this.situation,
			lead: this.team[this.o].stat.pts - this.team[this.d].stat.pts,
			last,
		};
	}

	override getClockFactor(): ClockFactor {
		const clockFactor = super.getClockFactor();
		if (
			clockFactor === "intentionalFoul" ||
			clockFactor === "runOutClock" ||
			!this.readSituation()
		) {
			return clockFactor;
		}

		// (The rest is in when the shot goes up, see getPossessionOutcome)
	}

	override shouldIntentionalFoul() {
		const read = this.readSituation();
		if (!read) {
			return super.shouldIntentionalFoul();
		}

		return (
			read.last &&
			this.t > 0.3 &&
			this.getNumFoulsUntilBonus() <= 10 &&
			Math.random() < read.situation.foul(this.t, read.lead)
		);
	}

	override getPossessionOutcome(clockFactor: ClockFactor): PossessionOutcome {
		// If winning at end of game, just run out the clock
		if (clockFactor === "runOutClock") {
			this.advanceClockSeconds(Infinity);
			this.playByPlay.logEvent({
				type: "endOfPeriod",
				t: this.o,
				clock: this.t,
				reason: "runOutClock",
			});
			return "endOfPeriod";
		}

		const tipInFromOutOfBounds =
			this.t <= TIP_IN_ONLY_LIMIT && this.sideOutOfBounds();
		const again = this.afterOwnBoard();
		if (again?.up) {
			return this.takeShot(
				this.lastOrbPlayer!,
				clockFactor,
				true,
				false,
				again,
			);
		}

		// With not much time on the clock at the end of a quarter, possession might end with the clock running out
		if (this.t <= 6 && !tipInFromOutOfBounds) {
			if (this.t <= 0.1 || Math.random() > (this.t / 8) ** (1 / 6)) {
				const period = this.team[this.o].stat.ptsQtrs.length;
				const pointDifferential =
					this.team[this.o].stat.pts - this.team[this.d].stat.pts;
				this.advanceClockSeconds(Infinity);
				this.playByPlay.logEvent({
					type: "endOfPeriod",
					t: this.o,
					clock: this.t,
					reason:
						clockFactor === "intentionalFoul"
							? "intentionalFoul"
							: period >= this.numPeriods && pointDifferential > 0
								? "runOutClock"
								: "noShot",
				});
				return "endOfPeriod";
			}
		}

		const read = this.readSituation();
		const timeoutAdvancesBall = this.timeoutAdvancesBall();
		const possessionStartsInFrontcourt =
			this.prevPossessionOutcome === "orb" ||
			this.prevPossessionOutcome === "nonShootingFoul" ||
			(this.prevPossessionOutcome === "timeout" && timeoutAdvancesBall);

		if (
			!possessionStartsInFrontcourt &&
			timeoutAdvancesBall &&
			this.t < 120 &&
			this.timeouts[this.o] > 0
		) {
			const pointDifferential =
				this.team[this.o].stat.pts - this.team[this.d].stat.pts;
			let takeTimeout = false;
			if (read) {
				const live = this.prevPossessionOutcome;
				takeTimeout =
					Math.random() <
					read.situation.timeout(
						this.t,
						read.lead,
						live === "drb" || live === "stl",
					);
			} else if (pointDifferential === 0) {
				if (this.t <= 10) {
					takeTimeout = true;
				}
			} else if (pointDifferential < 0) {
				// If comeback is very unlikely, no point in taking a timeout
				let comebackAttempt = false;
				if (this.t > 60 && pointDifferential >= -21) {
					comebackAttempt = true;
				} else if (this.t > 30 && pointDifferential >= -18) {
					comebackAttempt = true;
				} else if (this.t > 20 && pointDifferential >= -15) {
					comebackAttempt = true;
				} else if (this.t > 10 && pointDifferential >= -12) {
					comebackAttempt = true;
				} else if (this.t > 5 && pointDifferential >= -9) {
					comebackAttempt = true;
				} else if (this.t > 2 && pointDifferential >= -6) {
					comebackAttempt = true;
				} else if (pointDifferential >= -3) {
					comebackAttempt = true;
				}

				if (comebackAttempt) {
					if (this.t < 10) {
						// If time is really low, definitely take a timeout to advance ball
						takeTimeout = true;
					} else if (this.t < 25 && this.isClockRunning) {
						// If time is somewhat low, definitely take a timeout to advance ball
						takeTimeout = true;
					} else if (this.t < 60 && this.isClockRunning) {
						// If time is a little low, sometimes take a timeout to advance ball
						if ((this.t - 25) / (60 - 25) < Math.random()) {
							takeTimeout = true;
						}
					}
				}
			}

			if (takeTimeout) {
				this.isClockRunning = false;
				this.timeouts[this.o] -= 1;
				this.logTimeouts();
				this.playByPlay.logEvent({
					type: "timeout",
					clock: this.t,
					t: this.o,
					numLeft: this.timeouts[this.o],
					advancesBall: this.timeoutAdvancesBall(),
				});
				return "timeout";
			}
		}

		// With the horn in mind, who takes the shot and when is settled first: they
		// can lose the ball any time until then.
		const plan = read
			? this.planShot(
					read,
					clockFactor,
					possessionStartsInFrontcourt,
					!tipInFromOutOfBounds,
					again,
				)
			: undefined;

		// Simulate backcourt events, only if necessary
		if (!possessionStartsInFrontcourt) {
			// Turnover in backcourt? Actually for possessions starting in backcourt, currently this simulates
			if (this.t > 0.2 && Math.random() < this.probTov()) {
				let dt;
				if (plan?.seconds !== undefined && clockFactor !== "intentionalFoul") {
					dt = Math.max(
						Math.min(1, this.t / 2),
						plan.seconds * Math.sqrt(Math.random()),
					);
				} else if (this.t < 8 || clockFactor === "intentionalFoul") {
					dt = uniform(0.1, Math.min(this.t, 5));
				} else {
					dt = this.partOfTrip(LOST_AT, plan?.quick, clockFactor, false);
				}
				this.advanceClockSeconds(dt);
				return this.doTov();
			}

			// Offense loses ball out of bounds, but retains possession
			if (Math.random() < 0.01) {
				return this.doOutOfBounds(1);
			}
		}

		const quick = plan ? plan.quick : again && this.playedOn(again);
		const shooter = plan?.shooter ?? quick?.shooter ?? this.pickShooter();

		// Run back at them before they are set?
		const run =
			quick ?? (plan ? undefined : this.fastBreak(shooter, clockFactor));

		// Non-shooting foul?
		if (
			Math.random() < this.probNonShootingFoul() ||
			clockFactor === "intentionalFoul"
		) {
			let dt;
			if (clockFactor === "intentionalFoul") {
				if (this.t < 8) {
					if (this.t <= 0.2 || (this.t < 1 && Math.random() > this.t)) {
						// Time ran out while trying to foul
						this.advanceClockSeconds(Infinity);
						this.playByPlay.logEvent({
							type: "endOfPeriod",
							t: this.o,
							clock: this.t,
							reason: "intentionalFoul",
						});
						return "endOfPeriod";
					}
					dt = uniform(0.1, Math.min(this.t - 0.2, 4));
				} else {
					dt = uniform(1, 5);
				}
			} else {
				if (this.t < 2) {
					dt = uniform(0, this.t);
				} else {
					dt = this.partOfTrip(
						again ? FOULED_AT.again : FOULED_AT.set,
						run,
						clockFactor,
						possessionStartsInFrontcourt,
					);
				}
			}
			this.advanceClockSeconds(dt);
			this.isClockRunning = false;

			// In the bonus? Checks offset by 1, because the foul counter won't increment until doPf is called below
			const numFoulsUntilBonus = this.getNumFoulsUntilBonus();
			const inBonus = numFoulsUntilBonus <= 1;
			const onPurpose = clockFactor === "intentionalFoul";

			if (this.t <= 0) {
				throw new Error("Clock at 0 for non-shooting foul");
			}

			if (inBonus) {
				this.doPf({ t: this.d, type: "pfBonus", shooter, onPurpose });
			} else {
				this.doPf({ t: this.d, type: "pfNonShooting", onPurpose });
			}

			if (inBonus) {
				return this.doFt(shooter, 2);
			}

			return "nonShootingFoul";
		}

		const shotAt =
			plan?.seconds === undefined ? undefined : this.t - plan.seconds;

		// Time to advance ball to frontcourt
		if (!possessionStartsInFrontcourt && !run?.dt) {
			const upperLimitMin =
				clockFactor === "catchUp" ? 1 : clockFactor === "maintainLead" ? 4 : 2;
			const min = Math.max(Math.min(this.t - 0.3, upperLimitMin), 0);
			const upperLimitMax =
				clockFactor === "catchUp" ? 4 : clockFactor === "maintainLead" ? 8 : 6;
			const max = Math.max(Math.min(this.t - 0.3, upperLimitMax), 0);
			let dt = uniform(min, max);
			if (shotAt !== undefined) {
				dt = Math.min(dt, (this.t - shotAt) / 2);
			}
			this.advanceClockSeconds(dt);
		}

		// Shot!
		return this.takeShot(
			shooter,
			clockFactor,
			possessionStartsInFrontcourt,
			tipInFromOutOfBounds,
			run,
			shotAt,
		);
	}

	// Seconds a set lasts on average, once the ball is over half court
	setMean(clockFactor: ClockFactor, possessionStartsInFrontcourt: boolean) {
		return clockFactor === "catchUp"
			? 5
			: clockFactor === "maintainLead"
				? 12
				: possessionStartsInFrontcourt
					? FRONTCOURT_MEAN
					: SET_MEAN;
	}

	// Something ends the trip before the shot (a turnover, a foul): how many
	// seconds in. A part of what the shot would have taken - quick on a break,
	// late in a set.
	partOfTrip(
		[from, to]: readonly [number, number],
		run: Quick | undefined,
		clockFactor: ClockFactor,
		possessionStartsInFrontcourt: boolean,
	) {
		const latest = Math.min(
			this.t - 0.1,
			this.shotClock - this.possessionLength,
		);
		const quick = (run ?? this.fastBreak(this.pickShooter(), clockFactor))?.dt;
		const shot =
			quick ??
			(possessionStartsInFrontcourt ? 0 : uniform(2, 6)) +
				truncGauss(
					this.setMean(clockFactor, possessionStartsInFrontcourt),
					5,
					2,
				);
		return Math.min(latest, Math.max(0.3, shot * uniform(from, to)));
	}

	// An own board, just now: straight back up with it, or played on, and how
	// many seconds till the shot (see secondChance.ts)
	afterOwnBoard(): SecondChance | undefined {
		if (
			this.prevPossessionOutcome !== "orb" ||
			!this.lastOrbPlayer ||
			!this.playersOnCourt[this.o].includes(this.lastOrbPlayer) ||
			this.t <= 0.1
		) {
			return;
		}
		return secondChance(
			this.lastOrbPlayer.compositeRating.shootingAtRim +
				(this.college[this.o]?.atRimShift ?? 0),
			this.t,
			Math.min(this.shotClock, this.t - 0.1),
			this.lastOrbFrom,
		);
	}

	// An own board played on: who shoots, what, and off whose pass.
	playedOn({ dt }: SecondChance): Quick {
		const threes = kickOutThree(dt);
		if (this.numPlayersOnCourt > 1 && Math.random() < threwItHimself(dt)) {
			const passer = this.lastOrbPlayer!;
			const shooter = this.pickShooter(0, passer);
			return { shooter, passer, type: this.pickShotType(shooter, threes), dt };
		}
		const shooter = this.pickShooter();
		const passer =
			this.numPlayersOnCourt > 1 && Math.random() < foundInTime(dt)
				? this.pickPlayer("passing", this.o, PASSER_POWER, shooter)
				: undefined;
		return { shooter, passer, type: this.pickShotType(shooter, threes), dt };
	}

	// Who a shot from a set is for: his usage is his part of all the shots his
	// team takes, those he gets off its misses among them.
	pickShooter(stars = 0, exempt?: PlayerGameSim) {
		return this.pickPlayer(
			"usage",
			this.o,
			1.25 + stars,
			exempt,
			(ratio, i, total) =>
				Math.max(
					0.3 * ratio,
					ratio - (this.offTheGlass[this.o][i] ?? 0) * total,
				),
		);
	}

	// Who takes the shot, and - if the end of the period has a say in it - how
	// many seconds from now (see situation.ts)
	planShot(
		read: NonNullable<ReturnType<RealisticGameSim["readSituation"]>>,
		clockFactor: ClockFactor,
		possessionStartsInFrontcourt: boolean,
		timed: boolean,
		again: SecondChance | undefined,
	): { shooter: PlayerGameSim; seconds?: number; quick?: Quick } {
		const quick = again && this.playedOn(again);
		const shooter =
			quick?.shooter ??
			this.pickShooter(read.last ? read.situation.stars(this.t, read.lead) : 0);
		const run = quick ?? this.fastBreak(shooter, clockFactor);

		const mean =
			SET_OVER +
			(!possessionStartsInFrontcourt
				? BRING_UP_MEAN + SET_MEAN
				: this.prevPossessionOutcome === "timeout"
					? AFTER_TIMEOUT_MEAN
					: FRONTCOURT_MEAN);
		const seconds = timed
			? read.situation.shotTime({
					t: this.t,
					lead: read.lead,
					last: read.last,
					soonest: possessionStartsInFrontcourt ? 1 : 3,
					latest: Math.min(this.shotClock - 1, this.t - 0.1),
					mean,
					sd: 5,
					fastBreak: run?.dt,
				})
			: undefined;
		if (seconds === undefined || seconds === run?.dt) {
			return { shooter, quick: run };
		}

		return { shooter, seconds };
	}

	// The ball won live, with time to run: the shot he is going for, and - on a
	// fast break - how long from the ball won to it (see BREAKS).
	fastBreak(p: PlayerGameSim, clockFactor: ClockFactor): Quick | undefined {
		const won = this.prevPossessionOutcome;
		if (
			(won !== "drb" && won !== "stl") ||
			clockFactor === "maintainLead" ||
			this.t < 4
		) {
			return;
		}

		const type = this.pickShotType(p);
		const { share, mean, sd } = BREAKS[won];
		return {
			shooter: p,
			type,
			dt:
				Math.random() < share[type]
					? truncGauss(mean, sd, BREAK_SOONEST, this.t - 0.3)
					: undefined,
		};
	}

	// The shot he goes for, with time to pick one. A three can be likelier than
	// usual (its odds times `threes`): thrown out to him off an own board.
	pickShotType(p: PlayerGameSim, threes = 1) {
		const shootingThreePointerScaled = scaleHighThree(
			p.compositeRating.shootingThreePointer,
		);

		// Too many players shooting 3s at the low end - scale 0.35-0.45 to 0.1-0.45, and 0-0.35 to 0-0.1
		const threeTendencyShift = this.college[this.o]?.threeTendencyShift ?? 0;
		let shootingThreePointerScaled2 =
			threeTendencyShift === 0
				? shootingThreePointerScaled
				: scaleHighThree(
						p.compositeRating.shootingThreePointer + threeTendencyShift,
					);
		if (shootingThreePointerScaled2 < 0.35) {
			shootingThreePointerScaled2 =
				0 + shootingThreePointerScaled2 * (0.1 / 0.35);
		} else if (shootingThreePointerScaled2 < 0.45) {
			shootingThreePointerScaled2 =
				0.1 + (shootingThreePointerScaled2 - 0.35) * (0.35 / 0.1);
		}

		let probThree =
			0.67 * shootingThreePointerScaled2 * g.get("threePointTendencyFactor");
		const read = this.readSituation();
		if (read?.last && probThree < 1) {
			const need = read.situation.three(this.t, read.lead);
			probThree = (probThree * need) / (1 - probThree + probThree * need);
		}
		if (threes !== 1 && probThree < 1) {
			probThree = (probThree * threes) / (1 - probThree + probThree * threes);
		}
		if (Math.random() < probThree) {
			return "threePointer" as const;
		}

		const r1 = 0.8 * Math.random() * p.compositeRating.shootingMidRange;
		const r2 =
			Math.random() *
			(p.compositeRating.shootingAtRim +
				this.synergyFactor *
					(this.team[this.o].synergy.off - this.team[this.d].synergy.def)); // Synergy makes easy shots either more likely or less likely

		const r3 =
			Math.random() *
			(p.compositeRating.shootingLowPost +
				this.synergyFactor *
					(this.team[this.o].synergy.off - this.team[this.d].synergy.def)); // Synergy makes easy shots either more likely or less likely

		if (r1 > r2 && r1 > r3) {
			return "midRange" as const;
		}
		return r2 > r3 ? ("atRim" as const) : ("lowPost" as const);
	}

	getShotOdds({
		currentFatigue,
		p,
		passer,
		tipInFromOutOfBounds,
		up,
		goingFor,
		canBePassedIt,
	}: {
		currentFatigue: number;
		p: PlayerGameSim;
		passer: PlayerGameSim | undefined;
		tipInFromOutOfBounds: boolean;
		up: SecondChance["up"];
		goingFor: PickedShot | undefined;
		canBePassedIt: boolean;
	}) {
		const shootingThreePointerScaled = scaleHighThree(
			p.compositeRating.shootingThreePointer,
		);

		// In some situations (4th quarter late game situations depending on score, and last second heaves in other quarters) players shoot more 3s
		const diff = this.team[this.d].stat.pts - this.team[this.o].stat.pts;
		const quarter = this.team[this.o].stat.ptsQtrs.length;
		const read = this.readSituation();
		const forceThreePointer =
			(!read &&
				diff >= 3 &&
				diff <= 10 &&
				this.t <= 10 &&
				quarter >= this.numPeriods &&
				Math.random() > this.t / 60) ||
			(quarter < this.numPeriods &&
				this.t < 2 &&
				this.possessionLength <= 3 &&
				!this.sideOutOfBounds());

		const rushed = this.t < 2 && this.possessionLength < 6;

		if (this.t <= 0) {
			throw new Error("Clock at 0 when a shot is taken");
		}

		// Pick the type of shot and store the success rate (with no defense) in probMake and the probability of an and one in probAndOne
		let probAndOne;
		let probMake;
		let probMissAndFoul;
		const picked = forceThreePointer
			? "threePointer"
			: (goingFor ?? this.pickShotType(p));
		if (canBePassedIt && this.probAssisted(p, picked) > Math.random()) {
			passer = this.pickPlayer("passing", this.o, PASSER_POWER, p);
		}
		let type: ShotType = picked;
		let fgaLogType: FgaType | "fgaTpFake" | "fgaTp" | "fgaTipIn";
		if (tipInFromOutOfBounds && passer !== undefined) {
			fgaLogType = "fgaTipIn";
			type = "tipIn";
			probMissAndFoul = 0.02;
			probMake = 0.1 + p.compositeRating.shootingAtRim * 0.1;
			probAndOne = 0.01;
		} else if (up) {
			// In a crowd, and a tip has little on it: fewer go in than of his
			// other shots at the rim (NBA 54% of tips, 61% gathered, 2022-24)
			type = "putBack";
			fgaLogType = "fgaPutBack";
			const way = BACK_UP[up];
			probMissAndFoul = way.missAndFoul;
			probMake =
				(p.compositeRating.shootingAtRim * 0.3 + way.make) *
				g.get("twoPointAccuracyFactor");
			probAndOne = way.andOne;
		} else if (picked === "threePointer") {
			// Three pointer
			fgaLogType = g.get("threePointers") ? "fgaTp" : "fgaTpFake";
			probMissAndFoul = 0.02;
			probMake = shootingThreePointerScaled * 0.3 + 0.36;
			probAndOne = 0.01;

			// Better shooting in the ASG, why not?
			if (this.allStarGame) {
				probMake += 0.02;
			}
			probMake *= g.get("threePointAccuracyFactor");
		} else {
			if (picked === "midRange") {
				// Two point jumper
				fgaLogType = "fgaMidRange";
				probMissAndFoul = 0.07;
				probMake = p.compositeRating.shootingMidRange * 0.32 + 0.42;
				probAndOne = 0.05;
			} else if (picked === "atRim") {
				// Dunk, fast break or half court
				fgaLogType = "fgaAtRim";
				probMissAndFoul = 0.37;
				probMake = p.compositeRating.shootingAtRim * 0.41 + 0.54;
				probAndOne = 0.25;
			} else {
				// Post up
				fgaLogType = "fgaLowPost";
				probMissAndFoul = 0.33;
				probMake = p.compositeRating.shootingLowPost * 0.32 + 0.34;
				probAndOne = 0.15;
			}
			// Better shooting in the ASG, why not?
			if (this.allStarGame) {
				probMake += 0.1;
			}

			probMake *= g.get("twoPointAccuracyFactor");
		}

		let blocked;
		const usualBlk = this.probBlk() * (up ? BACK_UP[up].blocked : 1);
		const probBlk = blockedOdds(usualBlk, type);
		if (probBlk > Math.random()) {
			blocked = true;
		} else {
			blocked = false;

			let foulFactor =
				0.65 *
				(p.compositeRating.drawingFouls / 0.5) ** 2 *
				g.get("foulRateFactor") *
				(this.college[this.o]?.shootingFoulFactor ?? 1);

			if (this.allStarGame) {
				foulFactor *= 0.4;
			}

			probMissAndFoul *= foulFactor;
			probAndOne *= foulFactor;
			probMake =
				(probMake -
					0.25 * this.team[this.d].compositeRating.defense +
					this.synergyFactor *
						(this.team[this.o].synergy.off - this.team[this.d].synergy.def)) *
				currentFatigue;

			if (!tipInFromOutOfBounds && !up) {
				// Adjust probMake for end of quarter situations, where shot quality will be lower without much time
				if (rushed) {
					probMake *= Math.sqrt(this.possessionLength / 8);
				} else if (read) {
					probMake *= lateShot(this.t, picked === "threePointer");
				}

				// Assisted shots are easier
				if (passer !== undefined) {
					probMake += 0.025;
				}
			}

			if (probBlk !== usualBlk) {
				({ probMake, probMissAndFoul } = pastTheBlock(
					{ probMake, probMissAndFoul },
					usualBlk,
					probBlk,
				));
			}
		}

		return {
			blocked,
			desperation: forceThreePointer || rushed,
			fgaLogType,
			passer,
			probAndOne,
			probMake,
			probMissAndFoul,
			type,
		};
	}

	takeShot(
		p: PlayerGameSim,
		clockFactor: ClockFactor,
		possessionStartsInFrontcourt: boolean,
		tipInFromOutOfBounds: boolean,
		quick?: Quick | Extract<SecondChance, { up: string }>,
		shotAt?: number,
	) {
		// Straight back up with an own board?
		const up = quick && "up" in quick ? quick.up : undefined;
		const run = quick && "shooter" in quick ? quick : undefined;

		const currentFatigue = this.fatigue(p.energy);

		// Is this an "assisted" attempt (i.e. an assist will be recorded if it's made)? Known already, or it depends on the shot (getShotOdds)
		const inbounder =
			tipInFromOutOfBounds && !up && this.numPlayersOnCourt > 1
				? this.pickPlayer("passing", this.o, PASSER_POWER, p)
				: undefined;
		const canBePassedIt =
			!run?.passer &&
			!tipInFromOutOfBounds &&
			!up &&
			this.t > 1 &&
			this.numPlayersOnCourt > 1;

		// Ball is already in frontcourt. How long until the shot goes up?
		let lowerLimit = Math.min(this.t / 2, 2);
		let upperLimit = Math.min(
			this.shotClock - this.possessionLength,
			this.t - 0.1,
		);
		if (upperLimit < 0) {
			lowerLimit = 0;
			upperLimit = 0;
		}

		// Time from the ball being in the frontcourt to a shot
		let dt;
		if (tipInFromOutOfBounds) {
			dt = 0;
		} else if (quick?.dt !== undefined) {
			dt = quick.dt;
		} else if (shotAt !== undefined) {
			dt = this.t - shotAt;
		} else if (this.t <= 0.3) {
			dt = uniform(0, upperLimit);
		} else if (this.t < 1) {
			// Less than 1 second left
			dt = uniform(0.2, upperLimit);
		} else if (lowerLimit > upperLimit) {
			// Less than 2 seconds left
			dt = uniform(0.5, upperLimit);
		} else if (upperLimit - lowerLimit < 4) {
			// Due to being near the end of the quarter, upperLimit and lowerLimit are close
			dt = uniform(lowerLimit, upperLimit);
		} else {
			dt = truncGauss(
				this.setMean(clockFactor, possessionStartsInFrontcourt),
				5,
				lowerLimit,
				upperLimit,
			);
		}
		this.advanceClockSeconds(dt);

		// Turnovers for possessions that start in the frontcourt only (other turnovers are already handled above for the entire possession, although I guess it'd be better to do it here)
		if (possessionStartsInFrontcourt && !up) {
			if (Math.random() < this.probTov()) {
				return this.doTov(inbounder);
			}

			// Offense loses ball out of bounds, but retains possession
			if (Math.random() < 0.01) {
				return this.doOutOfBounds(1);
			}
		}

		const {
			blocked,
			desperation,
			fgaLogType,
			passer,
			probAndOne,
			probMake,
			probMissAndFoul,
			type,
		} = this.getShotOdds({
			currentFatigue,
			p,
			passer: run?.passer ?? inbounder,
			tipInFromOutOfBounds,
			up,
			goingFor: run?.type,
			canBePassedIt,
		});

		const baseLogInformation = {
			t: this.o,
			pid: p.id,
			clock: this.t,
		};
		const tipped = up === "tip" ? { tip: true as const } : undefined;
		if (
			fgaLogType === "fgaLowPost" ||
			fgaLogType === "fgaMidRange" ||
			fgaLogType === "fgaAtRim"
		) {
			this.playByPlay.logEvent({
				...baseLogInformation,
				type: fgaLogType,
			});
		} else if (fgaLogType === "fgaPutBack") {
			this.playByPlay.logEvent({
				...baseLogInformation,
				type: fgaLogType,
				...tipped,
			});
		} else if (fgaLogType === "fgaTp" || fgaLogType === "fgaTpFake") {
			this.playByPlay.logEvent({
				...baseLogInformation,
				type: fgaLogType,
				desperation,
			});
		} else if (fgaLogType === "fgaTipIn" && passer !== undefined) {
			this.playByPlay.logEvent({
				...baseLogInformation,
				type: fgaLogType,
				pidPass: passer.id,
			});
		}
		if (blocked) {
			return this.doBlk(p, type); // orb or drb
		}

		const advanceClock = () => {
			if (!this.isClockRunning) {
				// Time between shot and foul being called, rarely
				if (Math.random() < 0.1) {
					this.advanceClockSeconds(uniform(0, 0.2));
				}
				return;
			}

			// Time between the shot being released and the shot being decided (either make or miss, not including time to rebound)
			this.advanceClockSeconds(
				uniform(
					...((type === "atRim" || type === "tipIn" || type === "putBack"
						? [0.2, 0.5]
						: type === "lowPost"
							? [0.7, 1.1]
							: type === "midRange"
								? [0.9, 1.3]
								: [1.2, 1.9]) as [number, number]),
				),
			);
		};

		// Make
		if (probMake > Math.random()) {
			const andOne = probAndOne > Math.random();
			if (andOne) {
				this.isClockRunning = false;
			}
			advanceClock();
			return this.doFg(p, passer, type, andOne, tipped);
		}

		// Miss, but fouled
		if (probMissAndFoul > Math.random()) {
			this.isClockRunning = false;
			advanceClock();
			const threePointer = type === "threePointer" && g.get("threePointers");

			this.doPf({
				t: this.d,
				type: threePointer ? "pfTP" : "pfFG",
				shooter: p,
			});

			if (threePointer) {
				return this.doFt(p, 3);
			}

			return this.doFt(p, 2);
		}

		// Miss
		advanceClock();
		this.recordStat(this.o, p, "fga");
		let fgMissLogType: FgMissType | undefined;
		if (type === "tipIn") {
			this.recordStat(this.o, p, "fgaAtRim");
			fgMissLogType = "missTipIn";
		} else if (type === "putBack") {
			this.recordStat(this.o, p, "fgaAtRim");
			fgMissLogType = "missPutBack";
		} else if (type === "atRim") {
			this.recordStat(this.o, p, "fgaAtRim");
			fgMissLogType = "missAtRim";
		} else if (type === "lowPost") {
			this.recordStat(this.o, p, "fgaLowPost");
			fgMissLogType = "missLowPost";
		} else if (type === "midRange") {
			this.recordStat(this.o, p, "fgaMidRange");
			fgMissLogType = "missMidRange";
		} else if (type === "threePointer") {
			this.recordStat(this.o, p, "tpa");
			fgMissLogType = "missTp";
		} else {
			throw new Error(`Should never happen ${fgMissLogType}`);
		}

		this.playByPlay.logEvent({
			type: fgMissLogType,
			t: this.o,
			pid: p.id,
			clock: this.t,
			...tipped,
		});

		return this.doReb(p, type);
	}

	/**
	 * Probability that this shot is assisted.
	 *
	 * @return {number} Probability from 0 to 1.
	 */
	probAssisted(p: PlayerGameSim, type: PickedShot) {
		return assistedOdds(
			((0.632 * (2 + this.team[this.o].compositeRating.passing)) /
				(2 + this.team[this.d].compositeRating.defense)) *
				g.get("assistFactor"),
			type,
			p.compositeRating,
			this.playersOnCourt[this.o].map((p2) => p2.compositeRating),
		);
	}

	override probFt(p: PlayerGameSim) {
		const ftp = super.probFt(p);
		const college = this.college[this.o];
		if (!college) {
			return ftp;
		}

		const [base, slope] = college.ftFloor;
		return Math.min(
			0.95,
			Math.max(ftp, base + slope * p.compositeRating.shootingFT),
		);
	}

	override missesFtOnPurpose() {
		const read = this.readSituation();
		return (
			read?.last === true &&
			Math.random() < read.situation.missOnPurpose(this.t, read.lead)
		);
	}

	override probDrb(type: ShotType) {
		const probDrb = super.probDrb(type);
		const read = type === "ft" ? undefined : this.readSituation();
		return read?.last
			? 1 - (1 - probDrb) * read.situation.crash(this.t, read.lead)
			: probDrb;
	}

	// He gets his own miss more or less often than the others, by where he was
	override pickOffensiveRebounder(shooter: PlayerGameSim, type: ShotType) {
		const from = missedFrom(type);
		this.lastOrbFrom = from;
		return this.pickPlayer("rebounding", this.o, 5, undefined, (ratio, i) =>
			this.playersOnCourt[this.o][i] === shooter
				? ratio * OWN_MISS[from]
				: ratio,
		);
	}
}

export default RealisticGameSim;
