import type { Story } from "./story.ts";

// WHAT A GENERAL MANAGER SAYS. A point is one thing a side of a trade can
// say: when it is so and how much it counts (weight, by what the team really
// went by), and the ways of saying it, by who is talking (voices.ts). What is
// in braces is the story's (story.ts): a way whose facts the story doesn't
// have can't be said. {he}, {him} and {his} are the point's person (about),
// named instead where nobody has just spoken of him.
//
// Kept to what general managers sound like in front of cameras: measured, and
// particular to this deal. Nothing about ratings, odds or a price in numbers,
// and nothing a team didn't go by.

export type Tone = "plain" | "warm" | "careful" | "blunt" | "numbers" | "hoops";

export type Part =
	// Why the team did it.
	| "why"
	// Who came, why he fits, how long he is here.
	| "who"
	| "fit"
	| "terms"
	// Why he was the one to go, and what came back.
	| "him"
	| "got"
	| "also"
	// What it cost.
	| "price"
	// The people who left, and what it did before this.
	| "people"
	| "next";

export type PersonKey =
	| "inn"
	| "out"
	| "kid"
	| "kid2"
	| "helper"
	| "inn2"
	| "out2"
	| "match"
	| "best"
	| "hurt"
	| "moved"
	| "added";

export type Point = {
	id: string;
	part: Part;
	about?: PersonKey;
	// 0: not so. Otherwise how much it says about this deal: 3 the heart of
	// it, 1 worth a sentence if there's room.
	weight: (s: Story) => number;
	lines: Partial<Record<Tone, readonly string[]>>;
};

const yes = (x: unknown, weight: number) => (x ? weight : 0);

// ---- Any team that got the best player in the deal ------------------------

const BUYER: readonly Point[] = [
	{
		id: "titleNow",
		part: "why",
		weight: (s) => yes(s.contending && !s.champs && (s.now || s.later <= 0), 3),
		lines: {
			plain: [
				"We feel good about this team, and we wanted to feel even better about it.",
				"This is a year we want to look back on and say we did what we could.",
				"We have a team that can win it all, and that changes how you look at a trade like this.",

				"We think we can win a championship {soonest}, and this makes us more likely to do it.",
				"At {wlTop}, we have a team that can win a championship, and this is a better version of it.",
				"We won {wonTop} games last season, and we didn't want to just run it back.",
				"We {deep} last season. We wanted to come back with more than we had.",
				"There was a chance to get better in a season when it matters, so we took it.",
				"We've been close to where we want to be, and we thought this was the kind of move that closes the gap.",
			],
			warm: [
				"There's a real belief around this team right now, and we wanted to reward it.",
				"Everybody here has put a lot into getting to this point, and we don't take that lightly.",

				"This group has earned the right to go after a championship, and we want to give them every chance.",
				"Our players got us to {wlTop}. The front office owed them some help.",
				"That locker room believes it can win a championship {soonest}, and so do we.",
				"We {deep} last season, and that stayed with everybody in this building. This is for them.",
				"Our fans have been waiting on a season like this one, and we didn't want to look back wishing we'd done more.",
			],
			careful: [
				"We're in a fortunate position competitively, and we want to be good stewards of it.",
				"Our evaluation was that this team is close, and that being close is a reason to act.",

				"We believe we're in a position to compete for a championship {soonest}, and our job is to support that where we can.",
				"Given where we are at {wlTop}, we felt it was the right time to be aggressive.",
				"We're respectful of how difficult it is to win a championship, and we felt this improved our position.",
				"We like this team. We also felt there was an opportunity to strengthen it without changing who we are.",
				"Opportunities to contend don't come every year, and we try not to take them for granted.",
			],
			blunt: [
				"We can win it all. We'd be crazy not to push.",
				"Nobody hands you a championship. You go get it.",
				"If you're this close, you go.",

				"We're trying to win a championship, and this helps.",
				"We're {wlTop}. This is the time to push.",
				"We {deep} last season. That wasn't good enough.",
				"We're good. We want to be better than that {soonest}.",
				"The goal is a championship. Everything else comes after that.",
			],
			numbers: [
				"A small improvement means the most when you're near the top, and we're near the top.",
				"There may be four or five teams that can really win this thing. We wanted to be the one nobody wants to see.",

				"There are only so many seasons when a championship is realistic, and we think this is one of them.",
				"We're {wlTop}, and what matters now is how we match up with the two or three best teams, not the other twenty-seven.",
				"We won {wonTop} games last season. The gap we're trying to close is the one between that and a title.",
				"When you have a real shot {soonest}, help right now is worth more to you than it is to most teams.",
				"We looked at where we stood against the teams we'd have to beat, and we thought this moved us.",
			],
			hoops: [
				"When you get deep in the playoffs, every weak spot gets found. We have one fewer to hide now.",
				"Championship teams can win a game a few different ways, and this gives us another way.",

				"In the playoffs your rotation gets short, and we wanted one more player we could trust in it.",
				"We asked ourselves what it would take to beat the best teams in this league four times, and this was part of the answer.",
				"At {wlTop} we like how we're playing. We thought we were a piece short against the very best teams.",
				"We {deep} last season, and you learn what you're missing when you play that late.",
				"Teams that win it all have answers for every kind of lineup, and now we have another one.",
			],
		},
	},
	{
		id: "champs",
		part: "why",
		weight: (s) => yes(s.contending && s.champs, 3.2),
		lines: {
			plain: [
				"We won it all last season, and we'd like to do it again.",
				"Winning one doesn't make the next one any easier, so we kept working on the team.",
				"We know how hard it was to win last season, and we don't expect it to be easier {soonest}.",
			],
			warm: [
				"This group knows what it feels like to win a championship, and it wants another one as badly as we do.",
				"Last season was as good as it gets around here. We'd love for people to have that feeling twice.",
			],
			careful: [
				"We're proud of last season's championship, and we don't believe standing still is how you defend one.",
			],
			blunt: [
				"We won it all last season. Everybody else got better, so we did too.",
			],
			numbers: [
				"Repeating is harder than winning the first one, and we didn't want to try it with the exact same team.",
				"Most champions don't repeat, and a lot of them didn't change much. We'd rather change something.",
			],
			hoops: [
				"Every team in the league has spent months figuring out how to beat us. We wanted to give them something new to prepare for.",
			],
		},
	},
	{
		id: "titleKeep",
		part: "why",
		weight: (s) => yes(s.contending && !s.now && s.later > 0, 3),
		lines: {
			plain: [
				"We already like our chances {soonest}. This one was about the years after that.",
				"We want to be a team that contends every year, not once, and that's what this trade is for.",
			],
			warm: [
				"We think a lot of this group, and we want it to be playing for championships for a long time.",
				"We'd like the people who follow this team to have a lot of good springs ahead of them.",
			],
			careful: [
				"We believe in this team {soonest}, but we also have a responsibility to the seasons that follow.",
				"This was less about {soonest} than about sustaining what we've built.",
			],
			blunt: [
				"We're set up fine {soonest}. We were thinking about what comes next.",
				"One good year isn't the plan. We want a run of them.",
			],
			numbers: [
				"The balance we're always looking for is staying in the race {soonest} without giving up the three or four seasons after it.",
				"We measured this over several seasons, not one, and that's where it helps us most.",
			],
			hoops: [
				"Our best players won't be this age forever, and we wanted the next group learning alongside them now.",
			],
		},
	},
	{
		id: "window",
		part: "why",
		weight: (s) => yes(!s.contending && s.window >= 1, 3),
		lines: {
			plain: [
				"We're a couple of moves away, and this was one of them.",

				"We think we can be a contender by {window}, and this gets us closer.",
				"We're building something we think can win by {window}, and we needed another piece of it.",
				"We're not there yet, but we can see it from here, and this moves us along.",
			],
			warm: [
				"We think people are going to have a lot of fun watching this group over the next few years.",

				"We're excited about where this group is going. We think {window} can be a special year here.",
				"There's a lot to like about this young team, and we wanted to show them we're serious about getting there.",
			],
			careful: [
				"We've tried to add players at the right time, and with this group getting closer, the time felt right.",

				"We've been consistent that this is a process. We believe that by {window} we can be competing with the best teams, and this fits that.",
				"We feel good about our direction, and we thought this was the right step at the right time.",
			],
			blunt: [
				"We're coming. This speeds it up.",

				"We want to be contending by {window}. You don't get there by waiting.",
				"We're done just collecting talent. It's time to put a team together.",
			],
			numbers: [
				"We have {window} circled. The players we already have should be hitting their stride then, and we wanted this one with them.",
				"When we line up everybody's ages and contracts, it all points to {window}, and this fits.",
			],
			hoops: [
				"We like our core, and we think it's {window} or so when it's ready to play with anybody. It needed help around it.",
				"Young teams learn faster when there's more talent on the floor with them.",
			],
		},
	},
	{
		id: "betterNow",
		part: "why",
		weight: (s) =>
			yes(!s.contending && s.window < 1 && s.now && s.winp < 0.55, 2.6),
		lines: {
			plain: [
				"We saw a chance to improve without giving up too much, and those don't come along every week.",

				"We're not saying this makes us a championship team. It makes us better, and that's a start.",
				"We're {wlBad}, and nobody here is happy with that. This helps.",
				"We needed to be better than we've been, and this makes us better.",
				"We {exit} last season, and we think this gives us a chance to do more than that.",
			],
			warm: [
				"We want people to enjoy coming to our games again, and winning more of them is a good place to start.",

				"Our fans have been patient with us, and they deserve to see a better team.",
				"This group has hung in there at {wlMid}, and we wanted to help it.",
			],
			careful: [
				"We felt it was important to keep improving this roster, even if we aren't where we want to be yet.",

				"We're realistic about where we stand among the top teams, but we felt this was a responsible way to improve.",
				"We don't view any one trade as the answer. We do think this moves us forward.",
			],
			blunt: [
				"We want to win more games. This will help us win more games.",
				"{WlLastMid} last season wasn't good enough, so we changed something.",

				"We've lost {lostTen} of our last ten. We weren't going to sit on our hands.",
				"We weren't good enough. We're better today.",
				"{wlBad} speaks for itself. Something had to change.",
			],
			numbers: [
				"We're not trying to skip steps. Getting better this year is a step.",

				"There's still a gap between us and the best teams, and you don't usually close that with one trade. You can close some of it.",
				"We're {wlMid}, which tells you we're close to a lot of teams. A move like this can separate you.",
			],
			hoops: [
				"Players want to see the front office trying to win, and we are.",

				"We've been in a lot of games this season without enough to finish them, and this gives us more to work with.",
				"It gives our coaches another player they can count on, and we haven't had enough of those.",
			],
		},
	},
	{
		id: "betterGood",
		part: "why",
		weight: (s) =>
			yes(!s.contending && s.window < 1 && s.now && s.winp >= 0.55, 2.6),
		lines: {
			plain: [
				"We won {wonGood} games last season, and we'd like to find out if we can go further than that.",
				"We're {wlGood}, and we want to see how far this group can go.",
				"We're a good team trying to become a great one, and this is a step.",
			],
			warm: [
				"This team has been fun to watch at {wlGood}, and we wanted to add to it.",
				"We've got a good thing going here, and our players deserve to see us invest in it.",
			],
			careful: [
				"We're encouraged by where we are, and we're also realistic that there are a few teams ahead of us.",
				"We've established ourselves as a good team. The next step is the hardest one, and we want to take it carefully.",
			],
			blunt: [
				"We're good. We're not there yet. This helps.",
				"{WonGood} wins last season wasn't the finish line.",
				"We {exit} last season. We'd like to do better than that.",
			],
			numbers: [
				"Going from bad to good is easier than going from good to great, and we're at the second part now.",
				"We're {wlGood}, and it's the last few points of difference against the top teams that cost the most to find.",
			],
			hoops: [
				"We can beat anybody on the right night. We want to be able to do it on more of them.",
				"We {exit} last season, and we knew which spots we wanted to be stronger in.",
			],
		},
	},
	{
		id: "buildYoung",
		part: "why",
		weight: (s) =>
			yes(
				!s.contending && s.window < 1 && !s.now && !!s.inn && s.inn.age <= 25,
				2.8,
			),
		lines: {
			plain: [
				"We're looking for players we can grow with, and we think we found one.",
				"We're not close yet. We're trying to find the players who'll be here when we are.",
				"We're {wlBad}, so we're thinking in years right now, not weeks.",
			],
			warm: [
				"We want a group here that comes up together, and this is another step toward that.",
				"It's going to take some time, and we're grateful to the fans who are staying with us through it.",
			],
			careful: [
				"We're early in this, and our focus is on adding young talent whenever there's a sensible way to do it.",
				"We won {wonBad} games last season. We know this will take time, and we want to do it the right way.",
			],
			blunt: [
				"We need young talent. That's what this was.",
				"We're not one player away. We're after as many good young ones as we can get.",
			],
			numbers: [
				"A lot of our decisions right now come down to age. We want players whose best seasons line up with each other.",
				"We can afford to wait on a young player in a way a team in the playoff race can't.",
			],
			hoops: [
				"The best thing we can offer a young player right now is minutes, and we have them.",
				"We'd rather lose some games with players who are learning than win a few extra with players who won't be here.",
			],
		},
	},
	{
		id: "talent",
		part: "why",
		weight: (s) =>
			yes(
				!s.contending && s.window < 1 && !s.now && (s.inn?.age ?? 0) > 25,
				2.2,
			),
		lines: {
			plain: [
				"We're trying to raise the level of talent here, and this does that.",
				"We'd like to have more good players than we do, and now we have one more.",
				"We've got a lot of work left to do, and this is part of it.",
			],
			warm: [
				"We want this to be a place good players are happy to come to, and that starts with having some.",
				"There's still a long way to go here, but it's nice to have a day where we added somebody.",
			],
			careful: [
				"We had an opportunity to add an established player at a price we were comfortable with.",
				"This is one step of several, and we'll keep looking for the next one.",
			],
			blunt: [
				"We needed better players. We got one.",
				"Good player, fair price. We don't overthink those.",
			],
			numbers: [
				"You build a team out of players who are worth more to you than what you gave up, and we think that's what this is.",
				"We weren't chasing a certain number of wins with this. We thought it was good value.",
			],
			hoops: [
				"Young or old, you need players who know how to play, and we were short on them.",
				"It helps our younger players to share the floor with somebody established.",
			],
		},
	},
	{
		id: "hurt",
		part: "why",
		about: "hurt",
		weight: (s) => yes(s.current && s.now && s.slots.hurt, 1.9),
		lines: {
			plain: [
				"With {hurt} out, we've been short, and we didn't want to spend the season waiting.",
				"{hurt} is going to be out a while, and that's a lot to ask everybody else to cover.",
			],
			warm: [
				"We miss {hurt}, and until {he}'s back we wanted to get the rest of the group some help.",
			],
			careful: [
				"{hurt}'s injury was a factor. We're going to be patient with {him}, and this helps us do that.",
			],
			blunt: ["{hurt} is hurt. We needed another body who can play."],
			numbers: [
				"There are a lot of minutes to fill with {hurt} out, and this fills some of them.",
			],
			hoops: [
				"Losing {hurt} changed how we play, and we needed somebody to take on part of that load.",
			],
		},
	},
	// Who he is.
	{
		id: "star",
		part: "who",
		about: "inn",
		weight: (s) => yes(s.star, 3),
		lines: {
			plain: [
				"Any team in the league would want {inn}, and now {he} plays here.",
				"We think {inn} changes what this team can be.",

				"{inn} is one of the best players in this league.",
				"You don't get many chances to add a player as good as {inn}.",
				"{inn} {innDoing}, and there aren't many players who can do that.",
				"When a player like {inn} is available, you have to be in on it.",
				"{inn} makes everybody's job easier, starting with {best}'s.",
			],
			warm: [
				"{inn} is the kind of player kids here are going to be pretending to be in their driveways.",

				"We're thrilled to have {inn} here. Players like {him} don't come along often.",
				"I think everybody in our building got a little louder when we heard {inn} was going to be one of us.",
				"{inn} is {innHonors}, and we can't wait for our fans to see {him} in our uniform.",
			],
			careful: [
				"{inn}'s track record speaks for itself, and we're very pleased to add {him}.",

				"{inn} is among the top players in the league, and we feel fortunate to have been able to bring {him} here.",
				"We have a great deal of respect for what {inn} has done, and we think {he}'ll do more of it with us.",
				"Players of {inn}'s caliber are rarely available, and we took the opportunity very seriously.",
			],
			blunt: [
				"{inn} is better than almost everybody. That's why we did it.",

				"{inn} is a star. We didn't have enough of those.",
				"It's {inn}. We were always going to make that call.",
				"{inn} {innDoing}. Good luck with that.",
			],
			numbers: [
				"{inn} moves us more than any two or three smaller moves could have.",

				"{inn} {innDoing}. There's a short list of players who do that, and most of them are never traded.",
				"There are maybe thirty players in the league who change what you can be, and {inn} is one of them.",
				"{inn} is {innHonors} and only {innAge}. That combination almost never comes available.",
			],
			hoops: [
				"Late in a close game you want the ball in the hands of somebody like {inn}.",
				"Everybody else's shots get easier when the defense has to think about {inn} first.",

				"You put {inn} and {best} on the floor together and the other team has to pick its poison.",
				"{inn} is a player you have to build your whole game plan around, and now that's somebody else's problem.",
				"{inn} {innDoing}, and defenses know it's coming.",
			],
		},
	},
	{
		id: "starter",
		part: "who",
		about: "inn",
		weight: (s) => yes(s.starter && !s.star, 2.6),
		lines: {
			plain: [
				"{inn} is a proven player, and we're a better team with {him} out there.",
				"{inn} was high on our list, and we're happy it worked out.",

				"{inn} is going to have a big role for us.",
				"{inn} {innDoing}, and we're going to need that.",
				"We expect {inn} to help right away.",
				"{inn} makes our first group better.",
				"{inn} gives {best} some help.",
			],
			warm: [
				"We can't wait to get {inn} in here and get started.",

				"We're really happy to welcome {inn}. {He}'s going to be a big part of this.",
				"We've admired {inn} from across the court, and it's nice to have {him} on our side of it.",
			],
			careful: [
				"{inn} has been a very solid player in this league, and we expect that to continue here.",
				"We targeted {inn} specifically, and we believe the role here suits {him}.",

				"We see {inn} as somebody who can play a significant role here.",
				"We're going to ask a lot of {inn}, and we're comfortable with that.",
			],
			blunt: [
				"{inn} makes us better. That's really all there is to it.",

				"{inn} can play. We needed that.",
				"{inn} is going to play a lot, and that's why {he}'s here.",
			],
			numbers: [
				"Between what {inn} gives you and what players like that usually cost, we liked where this landed.",

				"{inn} {innDoing}, and we think that carries over here.",
				"{inn} was as good as anybody we could realistically get, and we looked at a long list.",
			],
			hoops: [
				"{inn} knows where to be and when to be there, and the coaches love that already.",

				"{inn} lets {best} play off the ball a little more, and that helps both of them.",
				"{inn} {innDoing}, and {he}'ll get good looks playing with this group.",
				"You can put {inn} out there to start a game and to finish one.",
			],
		},
	},
	{
		id: "depth",
		part: "who",
		about: "inn",
		weight: (s) => yes(s.rotation && !s.starter && !s.star, 2.3),
		lines: {
			plain: [
				"Seasons are long, and we think we'll be happy we have {inn} by the end of this one.",
				"{inn} is going to win us a few games that we might have let get away.",

				"{inn} gives us another player we can rely on off the bench.",
				"We wanted a deeper rotation, and {inn} helps with that.",
				"{inn} doesn't have to be the star here. {He} just has to do what {he} already does.",
			],
			warm: [
				"We're glad to have {inn}. It takes more than five players, and {he}'s going to matter here.",
				"{inn} is joining a good group, and we think {he}'ll fit right in.",
			],
			careful: [
				"{inn} fits a specific role for us, and we were deliberate about finding the right player for it.",

				"{inn} gives our coaching staff another option, and over a long season you use all of them.",
				"We value depth, and we think {inn} improves ours.",
			],
			blunt: [
				"{inn} knows {his} job. We need more of that.",

				"Our bench wasn't deep enough. {inn} fixes some of that.",
				"{inn} can play fifteen or twenty good minutes a night. We'll take it.",
			],
			numbers: [
				"You find out over a long season how much your bench matters. {inn} makes ours better.",
				"The minutes our starters sit are minutes you still have to win, and {inn} helps us there.",
			],
			hoops: [
				"{inn} doesn't need plays called for {him} to help you.",

				"{inn} can come in and hold a lead, and that's harder to find than people think.",
				"Now the second group has somebody like {inn}, and we don't have to rush our starters back in.",
			],
		},
	},
	{
		id: "rising",
		part: "who",
		about: "inn",
		weight: (s) => yes(s.rising, s.now || s.star ? 1.6 : 2.7),
		lines: {
			plain: [
				"{inn} is {innAge}, and we think {his} best basketball is ahead of {him}.",
				"{inn} is only {innAge} and still getting better.",
				"At {innAge}, {inn} can be part of this for a long time.",
			],
			warm: [
				"{inn} is {innYO} with a lot in front of {him}, and we're excited to be there for it.",
				"It's fun to think about what {inn} could be in a few years. {He}'s {innAge}.",
			],
			careful: [
				"{inn} is {innAge}. We're going to be patient, and we believe there's a good deal of growth ahead.",
				"We see {inn} as a long-term part of what we're doing here.",
			],
			blunt: [
				"{inn} is {innAge}. {He}'s going to get a lot better.",
				"{innAge} years old. You don't pass on that.",
			],
			numbers: [
				"{inn} is {innAge}, so we're buying the seasons when players usually improve, not the ones when they hold on.",
				"Three years from now {inn} still won't be thirty, and we think {he}'ll be a much better player.",
			],
			hoops: [
				"{inn} is {innAge} and {he} hasn't put it all together yet. We think {he} will, and we want it to happen here.",
				"There are things {inn} does at {innAge} that you can't teach. The rest is what our coaches are for.",
			],
		},
	},
	// Why he fits.
	{
		id: "fills",
		part: "fit",
		about: "inn",
		weight: (s) => yes(s.slots.need && s.rotation, 2),
		lines: {
			plain: [
				"We needed {need}, and {inn} is a good one.",
				"We've been looking for somebody who can {does}, and that's what {inn} does.",
				"{He} can {does}, and we didn't have enough of that.",
			],
			warm: [
				"This group is going to love playing with somebody who can {does}.",
				"{inn} can {does}, and that's going to make life easier for everyone around {him}.",
			],
			careful: [
				"We had identified {need} as an area to address, and {inn} addresses it.",
				"{His} ability to {does} was something we didn't feel we had enough of.",
			],
			blunt: [
				"We couldn't {does} well enough. {inn} can.",
				"We needed {need}. Now we have one.",
			],
			numbers: [
				"If you went down our rotation, the thing missing was somebody who can {does}. That's where {inn} helps the most.",
				"We could have added a scorer or a name. What this roster was missing was {need}.",
			],
			hoops: [
				"Put somebody next to {best} who can {does} and the whole floor looks different.",
				"{inn} can {does}, and lineups work better when somebody on the floor does that.",
				"We were asking players to {does} who aren't really built for it. Now we don't have to.",
			],
		},
	},
	{
		id: "backAgain",
		part: "fit",
		about: "inn",
		weight: (s) => yes(s.slots.innBefore, 2.4),
		lines: {
			plain: [
				"{inn} played {innBefore} here before, so we know who we're getting.",
			],
			warm: [
				"It's really nice to say welcome back to {inn}, who spent {innBefore} with us.",
			],
			careful: [
				"Having had {inn} here for {innBefore}, we were very comfortable with this.",
			],
			blunt: ["We know {inn}. {He} played here. We wanted {him} back."],
			numbers: [
				"You're always guessing a little with a new player. We had {inn} for {innBefore}, so there's less of that here.",
			],
			hoops: [
				"{inn} spent {innBefore} here, so it won't take {him} long to pick things back up.",
			],
		},
	},
	{
		id: "innHurt",
		part: "fit",
		about: "inn",
		weight: (s) => yes(s.inn?.hurt && !s.offseason, 2.2),
		lines: {
			plain: ["{inn} is hurt right now, and we knew that. We can wait."],
			warm: [
				"{inn} has some rehab ahead of {him}, and we're going to look after {him} here.",
			],
			careful: [
				"We're aware of {inn}'s injury, and we'll take our time bringing {him} back.",
			],
			blunt: ["Yes, {inn} is hurt. {He} won't be forever."],
			numbers: [
				"{inn}'s injury is one reason a player like this was available at all.",
			],
			hoops: [
				"When {inn} gets healthy we'll have a different team, and we're willing to wait for that.",
			],
		},
	},
	{
		id: "innMore",
		part: "also",
		about: "inn2",
		weight: (s) => yes(s.people.inn2, 1.5),
		lines: {
			plain: [
				"{inn2} is going to help us too.",
				"We got {inn2} in this as well, and {he}'s going to play.",
			],
			warm: [
				"We don't want {inn2} to get lost in this, because we're excited about {him} too.",
			],
			careful: [
				"{inn2} was important to us in this as well, and we expect {him} to contribute.",
			],
			blunt: ["Don't skip over {inn2}. We asked for {him}."],
			numbers: ["{inn2} would be a decent addition in a trade of {his} own."],
			hoops: [
				"{inn2} can give us real minutes, so it's two spots in the rotation, not one.",
			],
		},
	},
	// How long he is here.
	{
		id: "signed",
		part: "terms",
		about: "inn",
		weight: (s) => yes(s.signed && (s.starter || s.rising), 1.4),
		lines: {
			plain: [
				"{He}'s under contract through {innExp}, which was important to us.",
				"{He}'s signed through {innExp}, so this isn't a short-term thing.",
				"We have {him} through {innExp}, and that mattered.",
			],
			warm: [
				"{He}'s going to be here through {innExp}, so our fans will have time to get to know {him}.",
				"With {him} signed through {innExp}, we can all settle in and get to work.",
			],
			careful: [
				"Having {him} under contract through {innExp} gave us a level of comfort.",
				"The length of {his} contract, through {innExp}, was part of the appeal.",
			],
			blunt: [
				"{He}'s ours through {innExp}. No drama next summer.",
				"And {he}'s signed. Through {innExp}.",
			],
			numbers: [
				"We're getting {innYears} seasons of {him}, not a few months, and we thought about the cost with that in mind.",
				"{innPay} a year through {innExp} is a contract we're happy to have.",
			],
			hoops: [
				"It takes time to learn how to play with each other, and we have {him} through {innExp}.",
			],
		},
	},
	{
		id: "keep",
		part: "terms",
		about: "inn",
		weight: (s) => yes(s.keep && s.starter && !s.offseason, 1.5),
		lines: {
			plain: [
				"{His} contract is up after the season, and we expect to be able to keep {him}.",
				"{He} can be a free agent after the season, and we'd like {him} to stay.",
			],
			warm: [
				"{He} has a decision to make after the season, and we hope {he} feels at home here by then.",
			],
			careful: [
				"We're aware {his} contract is up after the season. We feel good about where that can go.",
			],
			blunt: ["{His} deal is up after the season. We plan to keep {him}."],
			numbers: [
				"{His} contract runs out after the season, and part of what we were paying for is the chance to re-sign {him}.",
			],
			hoops: [
				"{He}'s a free agent after the season, and winning is the best argument we can make to {him}.",
			],
		},
	},
	{
		id: "mayLeave",
		part: "terms",
		about: "inn",
		weight: (s) => yes(s.mayLeave && s.now && !s.offseason, 2.1),
		lines: {
			plain: [
				"We understand {he} can leave after the season. We made this trade for what {he} can do now.",
			],
			warm: [
				"{He} may only be here a few months, and we want them to be good ones.",
			],
			careful: [
				"We recognize there are no guarantees beyond this season. We were comfortable with that.",
			],
			blunt: [
				"Could {he} leave after the season? Sure. We're worried about this one.",
			],
			numbers: [
				"{His} contract is up after the season, so we looked at this as one run at it, and we didn't pay as if it were more.",
			],
			hoops: [
				"{He}'s here for this spring. We'll deal with the summer in the summer.",
			],
		},
	},
	// The price.
	{
		id: "firsts",
		part: "price",
		about: "inn",
		weight: (s) => yes(s.firstsOut.length >= 2, 1.8 + 0.2 * s.firstsOut.length),
		lines: {
			plain: [
				"{Cost} is a lot, and we thought hard about it. We'd do it again.",
				"We gave up {cost} because we think {inn} is worth it.",
				"We know what {cost} could turn into. We'd rather have {inn}.",
			],
			warm: [
				"Our scouts would have loved to have {cost}. They'd also love to work for a champion.",
				"{Cost} is a real commitment, and we made it because we believe in this group.",
			],
			careful: [
				"Parting with {cost} was not something we took lightly.",
				"We recognize {cost} is a significant price, and we were comfortable that it was a fair one.",
			],
			blunt: [
				"It cost {cost}. Good players cost a lot.",
				"Yes, it's {cost}. You can't put draft picks on the floor.",
			],
			numbers: [
				"If this team is as good as we think, {cost} won't turn into high ones, and we priced them that way.",
				"We've traded into {costTo} to do this, and we don't expect those to be early picks.",
				"Most first-round picks never become a player like {inn}. We gave up {cost} with that in mind.",
			],
			hoops: [
				"{Cost} might be good players someday. {inn} is one tonight.",
				"{Cost} won't help anybody for a few years. We'd like to have won something by then.",
			],
		},
	},
	{
		id: "firstOne",
		part: "price",
		about: "inn",
		weight: (s) => yes(s.firstsOut.length === 1, 1.3),
		lines: {
			plain: [
				"It cost us {costOne}, and we thought that was fair.",
				"We were willing to part with {costOne} to get {him}.",
			],
			warm: [
				"Nobody likes giving up {costOne}, but we felt good about who we were getting.",
			],
			careful: [
				"We weighed {costOne} carefully, and we were comfortable including it.",
			],
			blunt: ["{CostOne} is a fair price. We paid it."],
			numbers: [
				"We compared who we'd likely be drafting with {costOne} to {inn}, and it wasn't close.",
			],
			hoops: ["{CostOne} is a maybe. We know what {inn} can do."],
		},
	},
	{
		id: "gaveGood",
		part: "price",
		about: "out",
		weight: (s) => yes(s.outGood, s.outTop ? 2.1 : 1.1),
		lines: {
			plain: [
				"To get a good player you have to give one up, and {out} is a good player.",
				"{out} was the hard part of this for us.",
				"We didn't want to move {out}, but there wasn't a deal without {him}.",
			],
			warm: [
				"It was hard to say goodbye to {out}, and we want to thank {him} for everything {he} did here.",
				"{out} did a lot for us, and we hope {he} does great things there.",
			],
			careful: [
				"{out} has real value, and that was reflected in the conversation. We wish {him} the best.",
				"Including {out} was a difficult decision, and one we talked through at length.",
			],
			blunt: [
				"They wanted {out}. That's what it took.",
				"We liked {out}. We like this better.",
			],
			numbers: [
				"{out} is {outAge} and a good player, so this wasn't free. We thought we came out ahead.",
				"We're giving up {out}, and we should be honest that we'll have to replace what {he} gave us.",
			],
			hoops: [
				"We'll miss what {out} gave us. We think the pieces fit together better now.",
				"{out} {outDoing}, and somebody else here has to pick that up now.",
			],
		},
	},
	{
		id: "matching",
		part: "price",
		about: "match",
		weight: (s) => yes(s.people.match, 1.2),
		lines: {
			plain: ["{match}'s contract had to be in this for the salaries to work."],
			warm: [
				"{match} ended up in this because of how the salaries have to work, and we appreciate everything {he} did here.",
			],
			careful: [
				"The trade rules require salaries to match, and {match} was part of making that work.",
			],
			blunt: ["Salaries have to match. That's why {match} is in the deal."],
			numbers: [
				"When you bring in a contract like {inn}'s, that much salary has to go out, and {match} was most of the answer.",
			],
			hoops: [
				"{match} can still help somebody. We needed {his} salary to make the trade legal.",
			],
		},
	},
];

// ---- A team that gave up the best player in the deal -----------------------

const SELLER: readonly Point[] = [
	{
		id: "farBad",
		part: "why",
		weight: (s) =>
			yes(s.noShot && !s.better && s.winp < 0.42 && (s.current || s.past), 2.6),
		lines: {
			plain: [
				"We're {wlBad}, and more of the same was only going to get us more of the same.",

				"We're {wlBad}. We have to make decisions for where we are, not where we'd like to be.",
				"We won {wonBad} games last season, and one player wasn't going to change that.",
				"At {wlBad}, holding on to everybody isn't a plan.",
				"We've got a long way to go, and we have to be honest about that.",
			],
			warm: [
				"We know a season like {wlBad} is hard on the people who come out every night, and we owe them a real plan.",
				"Our fans sat through {wlLastBad} last season. We're doing this so they don't have to do that again and again.",
			],
			careful: [
				"A record like {wlBad} asks you to look at everything, and we have.",

				"At {wlBad}, we have a responsibility to look past this season.",
				"After going {wlLastBad}, we felt it was important to take a longer view.",
			],
			blunt: [
				"{wonBad} wins last season. That's not a slump, that's who we were.",

				"We're {wlBad}. Nobody's untouchable at {wlBad}.",
				"We went {wlLastBad} last season. That tells you what we need, and it isn't more of the same.",
				"We've lost {lostTen} of our last ten. It's time to start over on some things.",
			],
			numbers: [
				"We won {wonBad} games last season. The teams playing in June win twice that many, and you don't make that up in one summer.",
				"{wlBad} is not a rounding error. The honest read is that we're years away, not months.",
			],
			hoops: [
				"At {wlBad}, there's no lineup change that fixes it. You need different players.",

				"We've played a lot of basketball at {wlBad}, and what we've learned is that we need more talent.",
				"You watch enough losses and you stop asking about effort and start asking about the roster.",
			],
		},
	},
	{
		id: "farMid",
		part: "why",
		weight: (s) =>
			yes(
				s.noShot &&
					!s.better &&
					s.winp >= 0.42 &&
					s.winp < 0.55 &&
					(s.current || s.past),
				2.5,
			),
		lines: {
			plain: [
				"{WlLastMid} was about what we were last season, and we didn't think {soonest} was going to be much different.",

				"We're {wlMid}, and we didn't see a path from there to a championship with this group.",
				"We went {wlLastMid} last season, and we didn't think running it back would get us where we want to go.",
				"We've been in the middle for a while, and the middle is a hard place to get out of.",
			],
			warm: [
				"Our players have competed every night to get to {wlMid}. Our job is to think about what's next, and that's not always fun.",
				"I give last season's team a lot of credit. {WlLastMid} took real work. We just need more than that here.",
			],
			careful: [
				"At {wlMid}, we asked whether this group had another level in it, and we weren't convinced.",

				"We've been competitive at {wlMid}, and we respect that. We also have to weigh how far that can take us.",
				"We {exit} last season, and after some long conversations we felt a change in direction was appropriate.",
			],
			blunt: [
				"{WlLastMid} last season. We're not interested in another one of those.",

				"{WlMid} doesn't win you anything.",
				"We {exit} last season. We weren't going to do that again on purpose.",
				"We were stuck. Now we're not.",
			],
			numbers: [
				"{WlMid} is about the worst place to be. You're not winning in June and you're not picking near the top either.",
				"We looked at last season's {wlLastMid} from every angle, and the ceiling was about the same from all of them.",
			],
			hoops: [
				"We can play with a lot of teams. We can't beat the great ones, and that's the job.",
				"We {early} last season, and the difference between us and the team that beat us was talent.",
			],
		},
	},
	{
		id: "farGood",
		part: "why",
		weight: (s) =>
			yes(
				s.noShot && !s.better && s.winp >= 0.55 && (s.current || s.past),
				2.6,
			),
		lines: {
			plain: [
				"{WlGood} is good. We were looking for a way to be more than good, and we didn't have it here.",

				"We're {wlGood} and proud of it, but we didn't believe this group was going to win a championship.",
				"We won {wonGood} games last season and still {exit}. We had to ask why.",
			],
			warm: [
				"Our players have earned that {wlGood} record, and this isn't a knock on any of them.",
				"Those {wonGood} wins last season meant something to this city. We made this decision because we want more than that for it.",
			],
			careful: [
				"We recognize this may surprise people with us at {wlGood}. We looked at it honestly against the best teams, and there was still a gap.",
				"We had a good season, and we {exit}. Both of those things informed this.",
			],
			blunt: [
				"We're {wlGood}. We're also not beating the best team in this league, and we know it.",
				"We won {wonGood} games and {exit}. Good isn't the goal.",
			],
			numbers: [
				"There's a difference between a {wlGood} team and a championship team, and we were on the wrong side of it.",
				"{WonGood} wins gets you in the playoffs. It didn't get us near the end of them.",
			],
			hoops: [
				"We can win plenty of nights in the regular season. The playoffs ask a different question, and we don't love our answer.",
			],
		},
	},
	{
		id: "build",
		part: "why",
		weight: (s) => yes(s.noShot && !s.better && s.build >= 2, 2.7),
		lines: {
			plain: [
				"We think our best chance to win is a few years off, closer to {build}, and we're making decisions with that in mind.",
				"We're building toward {build}, not {soonest}, and every move has to fit that.",
			],
			warm: [
				"We've asked our fans to be patient with us. We really do think {build} is going to be worth it.",
			],
			careful: [
				"Our timeline points to somewhere around {build}, and we've tried to be disciplined about that.",
				"We'd all like it to happen sooner, but we believe {build} is realistic, and we want to do this properly.",
			],
			blunt: [
				"We're not winning a championship {soonest}. We might in {build}.",
				"This is a {build} trade. Judge it then.",
			],
			numbers: [
				"If you map out our players' ages, {build} is about when it comes together. We'd rather have value then than now.",
				"Everything we do has to answer one question, which is whether it helps us in {build}.",
			],
			hoops: [
				"Our best young players need a few more years, and we want them to have real help in {build}.",
			],
		},
	},
	{
		id: "noShot",
		part: "why",
		weight: (s) => yes(s.noShot && !s.better, 1.9),
		lines: {
			plain: [
				"We were good enough to be interesting and not good enough to win it all. We wanted to change that.",
				"We tried to be honest about how far away we are, and it's further than one season.",
				"There wasn't a version of this roster we could see winning it all {soonest}.",

				"We didn't see this team winning a championship {soonest}, so we started looking further out.",
				"We'd rather take a step back on purpose than stay in place by accident.",
			],
			warm: [
				"These are the hard ones. We think people here would rather have a plan than a promise.",
				"We want to give this city a team it can believe in, and we weren't there yet.",
				"I understand if people are upset today. I'd ask them to look at the whole picture with us.",
				"We care about winning here, and sometimes that means doing the part nobody enjoys.",
			],
			careful: [
				"We evaluated this from the standpoint of the next several seasons, not just {soonest}.",
				"Our view is that patience now gives us a better chance later.",
				"It's important for us to be disciplined about what stage we're in.",
				"We took a hard look at where we were headed, and we felt this gave us a better path.",
			],
			blunt: [
				"We're not a contender. Pretending doesn't help.",
				"What we had wasn't enough. Everybody could see it.",
				"We needed a new direction. This is it.",
				"This team wasn't winning a championship. So we changed it.",
			],
			numbers: [
				"The best few teams in the league are well ahead of us, and we asked what gets us there fastest. Waiting didn't.",
				"A team like ours should be trading today for tomorrow whenever the price is right.",
				"We put our chances {soonest} next to what we were offered, and the offer was worth more.",
				"You can only pay for the present or the future with most of these decisions, and our future is worth more.",
			],
			hoops: [
				"You can tell pretty quickly if a group has a championship in it. We like these players, but we didn't see one.",
				"We were working too hard for the wins we were getting.",
				"We need more top-end talent, and you don't find it by keeping everything the same.",
				"We weren't a player away. When you're not a player away, you have to think differently.",
			],
		},
	},
	{
		id: "better",
		part: "why",
		weight: (s) => yes(s.better, 2.8),
		lines: {
			plain: [
				"We think we're a better team today than we were yesterday.",
				"We did this because it makes us better, {soonest} included.",
				"This isn't a step back. We think we got better.",
			],
			warm: [
				"I know it's strange to trade a player like that and say we got better, but we really believe we did.",
			],
			careful: [
				"We don't see this as a team taking a step back. On balance, we believe it strengthens us.",
			],
			blunt: [
				"We got better. That's the reason.",
				"People will look at the biggest name in the deal. We looked at the whole deal.",
			],
			numbers: [
				"The best player in a trade isn't always the best side of it. Adding up everything we got, we like ours.",
			],
			hoops: [
				"It takes more than one player, and we think our rotation is stronger now.",
			],
		},
	},
	{
		id: "value",
		part: "why",
		weight: (s) => yes(!s.noShot && !s.better && s.sameNow, 2.5),
		lines: {
			plain: [
				"We like our team {soonest}, and we still do after this. The return was too good to pass up.",
				"This came down to what we were getting back.",
			],
			warm: [
				"We still believe in this group {soonest}. This was a chance to take care of the future at the same time.",
			],
			careful: [
				"We don't believe this changes what we're capable of {soonest}, and it gives us more flexibility down the road.",
			],
			blunt: [
				"{They} valued {out} more than we did. That's how trades happen.",
			],
			numbers: [
				"We didn't think our chances {soonest} moved much either way. What we have for later moved a lot.",
			],
			hoops: [
				"We've got enough here to play the way we want to play. This gives us more to work with down the line.",
			],
		},
	},
	{
		id: "worthIt",
		part: "why",
		weight: (s) => yes(!s.noShot && !s.better && !s.sameNow, 2.5),
		lines: {
			plain: [
				"We understand what we're giving up {soonest}. We thought the return was worth it.",
			],
			warm: [
				"This one's going to sting for a while, and we get that. We think people will feel differently about it in time.",
			],
			careful: [
				"We know this affects us {soonest}, and we felt the long-term benefit justified that.",
			],
			blunt: ["We'll be a little worse {soonest}. We'll be better after that."],
			numbers: [
				"We gave up some of {soonest} to get more of the seasons after it, and we think that was a good exchange.",
			],
			hoops: [
				"Other players here are going to have to step into bigger roles {soonest}. We think some of them are ready.",
			],
		},
	},
	// Why he was the one to go.
	{
		id: "burden",
		part: "him",
		about: "out",
		weight: (s) => yes(s.burden, 3.5),
		lines: {
			plain: [
				"{out} is owed {outOwed}, and we felt that money could do more for this team somewhere else.",
				"This was mostly about {out}'s contract. {He}'s owed {outOwed}, and it limited what else we could do.",
			],
			warm: [
				"{out} did everything we asked. {His} contract, {outOwed}, just made it hard to put enough around everybody.",
			],
			careful: [
				"With {out} owed {outOwed}, we felt we needed more flexibility than we had.",
			],
			blunt: [
				"{outOwed}. We needed out of that contract.",
				"{out}'s contract was too much for what we are right now.",
			],
			numbers: [
				"{out} is owed {outOwed}. On this team, that was more than we could make back on the floor.",
			],
			hoops: [
				"You can only have so much of your payroll in one spot, and {out} is owed {outOwed}.",
			],
		},
	},
	{
		id: "leaving",
		part: "him",
		about: "out",
		weight: (s) => yes(s.leaving && !s.burden, 3.4),
		lines: {
			plain: [
				"{out}'s contract is up after the season, and we weren't confident we could keep {him}.",
				"{out} can be a free agent after the season, and we couldn't risk losing {him} for nothing.",
			],
			warm: [
				"We'd have loved to keep {out}. With {his} contract running out, we didn't think it was going to work out that way.",
				"{out} has earned the right to choose where {he} plays next. We had to plan for the chance that it wasn't here.",
			],
			careful: [
				"With {out} able to become a free agent after the season, we had to consider the possibility of getting nothing in return.",
				"There was real uncertainty about {out} beyond this season, and we didn't feel we could leave that to chance.",
			],
			blunt: [
				"{out} was probably leaving after the season. Now we have something to show for it.",
				"We weren't going to watch {out} walk for nothing.",
			],
			numbers: [
				"{out}'s contract is up after the season. A few more months of {him} wasn't worth what we were offered.",
				"You can lose a free agent for nothing exactly once before you learn. With {out}'s deal running out, we moved first.",
			],
			hoops: [
				"{out} is a good player on an expiring contract, and for a team in our spot that clock runs fast.",
			],
		},
	},
	{
		id: "cheaper",
		part: "him",
		about: "out",
		weight: (s) => yes(s.cheaper && !s.leaving && !s.burden, 3),
		lines: {
			plain: [
				"{out} is a good player, but {he}'s owed {outOwed}. {inn} can help us for a lot less.",
			],
			warm: [
				"We think the world of {out}. {inn} can help us too, for a good deal less, and that lets us do more for the whole group.",
			],
			careful: [
				"{out} is owed {outOwed}. Bringing in {inn} at a lower number gives us more ways to keep improving.",
			],
			blunt: [
				"{inn} costs a lot less than {out}. The gap between them isn't that big.",
			],
			numbers: [
				"{out} makes {outOwed}. {inn} gives us a lot of that for much less, and the difference is room to add somebody else.",
			],
			hoops: [
				"{inn} can take a lot of {out}'s minutes, and it frees us up to go get more help.",
			],
		},
	},
	{
		id: "old",
		part: "him",
		about: "out",
		weight: (s) =>
			yes(
				s.noShot &&
					!s.better &&
					!s.burden &&
					!s.leaving &&
					(s.out?.age ?? 0) >= 29,
				2.8,
			),
		lines: {
			plain: [
				"{out} is {outAge}, and we didn't want to spend what {he} has left on a team that's still putting itself together.",

				"{out} is {outAge} and can help a team that's trying to win now. That isn't us yet.",
				"{out} still has a lot to give, but {he}'s {outAge}, and we're looking further ahead than that.",
			],
			warm: [
				"At {outAge}, {out} deserves to be playing in big games, and we couldn't promise {him} that here.",
				"{out} gave us {outStay} good years. {He}'s {outAge}, and we wanted {him} to have a chance to win.",
			],
			careful: [
				"At {outAge}, {out} is at a stage where winning now matters, and we respect that.",

				"{out} is {outAge}, and we recognized that {his} timeline and ours were different.",
			],
			blunt: [
				"{out} is {outAge}. We're going younger.",

				"{out} is {outAge}. We won't be good until {he}'s done.",
				"{out} is better for {them} than for us right now. That's just age.",
			],
			numbers: [
				"{out} is {outAge}, and nobody's market gets better from there.",

				"{out} is {outAge}. By the time we expect to be good, {he}'d be close to finished, so {his} value to us only went one way.",
			],
			hoops: [
				"{out} still has plenty of good basketball left, and {them} have a real use for it.",
				"{out} can still play. At {outAge}, {he} should be doing it for something in the spring.",
			],
		},
	},
	{
		id: "prime",
		part: "him",
		about: "out",
		weight: (s) =>
			yes(
				s.noShot &&
					!s.better &&
					!s.burden &&
					!s.leaving &&
					s.outTop &&
					(s.out?.age ?? 0) >= 25 &&
					(s.out?.age ?? 0) < 29,
				2.8,
			),
		lines: {
			plain: [
				"{out} did {his} part here. The rest of us didn't get enough around {him} in time.",

				"{out} is {outAge} and in {his} prime, and we didn't expect to be ready to win while that's still true.",
				"{out} is a very good player. We just weren't going to be good enough, soon enough, for that to matter.",
				"{out} is {outAge}. By the time we're ready to compete for a championship, {his} best years might be behind {him}.",
			],
			warm: [
				"{out} {outDoing}, and {he} did it on a team that wasn't giving {him} much help. {He} deserves a better chance than that.",
				"You never want to trade a player like {out}. We just didn't think it was fair to spend {his} best years on our rebuild.",
			],
			careful: [
				"{out} is at the height of {his} career, and we weren't in a position to make the most of it.",

				"{out} is an outstanding player. {He}'s also {outAge}, and we had to weigh that against when we expect to compete.",
				"We think very highly of {out}. This was about where {he} is in {his} career compared to where we are.",
			],
			blunt: [
				"{out} is great. We're not. Something had to give.",
				"{out} is going to win a lot sooner with {them} than {he} would have here.",
				"We'd have wasted {out}'s prime. {They} won't.",
			],
			numbers: [
				"{out} is {outAge}. {His} best years are the next few, and those aren't the years we're aiming at.",
				"A player like {out} is worth the most to a team that's already good. That's why {them} could offer more than {he} was worth to us.",
			],
			hoops: [
				"{out} makes a good team great. We needed to be a good team first.",

				"{out} {outDoing}, and we were still losing. That tells you it wasn't about {him}.",
				"One great player keeps you respectable. It takes more than that to win, and we didn't have the rest of it.",
			],
		},
	},
	{
		id: "ordinary",
		part: "him",
		about: "out",
		weight: (s) =>
			yes(
				s.noShot &&
					!s.better &&
					!s.burden &&
					!s.leaving &&
					!s.outTop &&
					(s.out?.age ?? 0) >= 25 &&
					(s.out?.age ?? 0) < 29,
				2.6,
			),
		lines: {
			plain: [
				"{out} has been a good player for us, but we need to be thinking longer term.",
				"{out} helps a good team more than {he} helps us right now.",
			],
			warm: [
				"We enjoyed having {out} here, and we think this is a good spot for {him}.",
			],
			careful: [
				"We think highly of {out}, but at {outAge} {he} didn't line up with where we're headed.",
			],
			blunt: ["We like {out}. We need other things more."],
			numbers: [
				"{out} is {outAge}, and we'd rather have those minutes going to somebody who'll be here in five years.",
			],
			hoops: [
				"{out} knows how to play, and that matters more on a team with something to play for.",
			],
		},
	},
	{
		id: "young",
		part: "him",
		about: "out",
		weight: (s) =>
			yes(
				!s.better &&
					!s.burden &&
					!s.leaving &&
					!s.cheaper &&
					(s.out?.age ?? 99) < 25,
				2.8,
			),
		lines: {
			plain: [
				"{out} is going to have a good career. We just thought we could do more with what {them} offered.",

				"{out} is {outAge} and has a bright future, so this wasn't easy. What we got back made the decision for us.",
				"It's never easy to trade {outYO} like {out}. In the end, we thought this did more for us.",
			],
			warm: [
				"{out} is {outAge}, and we hope we're all watching {him} in a lot of big games. We'll be happy for {him}.",

				"We really like {out}. {He}'s {outAge}, and we'll be watching {him} for a long time and rooting for {him}.",
				"Trading somebody as young as {out} keeps you up at night. We talked about it for a long time.",
			],
			careful: [
				"{out} is a talented young player, and that's exactly why the return was what it was.",

				"{out} is {outAge} and has a great deal ahead of {him}. We'd only have considered it for a significant return.",
				"We weren't looking to move {out}. The offer got to a point where we had to consider it.",
			],
			blunt: [
				"Trading a kid like {out} is a risk. So is not trading {him}.",

				"{out} might be really good. We know that. We still liked our side of it.",
				"{out} is {outAge}. You trade a player like that when somebody pays you enough, and {they} did.",
			],
			numbers: [
				"{out} is {outAge}, and the price for a player with that much ahead of {him} is never higher than it is now.",

				"With {outYO} you're trading what {he} might become. We thought we got paid for most of that already.",
				"{out} is one young player. We got more than one chance back for {him}, and at this stage we want chances.",
			],
			hoops: [
				"We saw {out} every day, so we know what {them} are getting. We think they'll be happy, and we think we will be too.",

				"{out} is going to be a good player. We weren't sure {he}'d be one in the way this team is going to play.",
			],
		},
	},
	{
		id: "hardName",
		part: "him",
		about: "out",
		weight: (s) =>
			yes(
				!s.burden && !s.leaving && !s.cheaper,
				s.better || !s.noShot ? 2.2 : 0.8,
			),
		lines: {
			plain: [
				"{out} is a good player, and {they} are getting somebody who can help them.",
				"It's hard to give up a player like {out}, but this puts us in a better position.",
			],
			warm: [
				"We're going to miss {out}, and I want to say that before anything else.",
			],
			careful: [
				"{out} was an important player here, and we didn't make this decision quickly.",
			],
			blunt: ["{out} is good. We'd still make this trade."],
			numbers: [
				"We know what {out} gives you every night. We also know what it would have cost us to say no.",
			],
			hoops: ["{out} {outDoing}, and we'll have to make that up as a group."],
		},
	},
	{
		id: "bidding",
		part: "price",
		about: "out",
		weight: (s) => yes(s.outGood && s.slots.crowd, 1.3),
		lines: {
			plain: [
				"We heard from a lot of teams, and this was the best offer.",
				"There was plenty of interest in {out}, and we liked this deal the most.",
			],
			warm: [
				"The number of teams that asked about {out} tells you what people think of {him}.",
			],
			careful: [
				"There was considerable interest around the league, and we were able to be selective.",
			],
			blunt: [
				"Everybody called about {out}. {They} came with the most.",
				"We had options. We took the best one.",
			],
			numbers: [
				"With so many teams asking about {out}, we were confident we were getting a fair market price.",
			],
			hoops: [
				"A lot of coaches around the league would like to have {out}, and that helped us.",
			],
		},
	},
	{
		id: "fewBidders",
		part: "price",
		about: "out",
		weight: (s) => yes(s.outGood && s.slots.few, 1.1),
		lines: {
			plain: [
				"We talked to {few} teams about {out}, and this was the one that made sense.",
			],
			warm: [
				"More than one team wanted {out}, and we think this is a good place for {him}.",
			],
			careful: [
				"There were {few} teams with real interest, and we took our time with each of them.",
			],
			blunt: ["{Few} teams wanted {out}. This was the best offer of them."],
			numbers: [
				"We had {few} teams to compare, and this offer did the most for us.",
			],
			hoops: [
				"{Few} teams saw a spot for {out}, and {them} saw the biggest one.",
			],
		},
	},
	// What came back.
	{
		id: "haul",
		part: "got",
		weight: (s) => yes(s.firstsIn.length >= 2, 2.6),
		lines: {
			plain: [
				"{Haul} were more than we expected to be able to get.",
				"We came away with {haul}, and that's a good start on whatever comes next.",

				"{Haul} give us a real chance to build a better team.",
				"We got {haul} between {haulFrom} and {haulTo}, and they give us a lot of ways to add talent.",
				"{Haul} mean we can draft, or go get somebody when the time is right.",
			],
			warm: [
				"{Haul} mean a lot of draft nights to look forward to around here.",
				"With {haul} coming, there's going to be a new face to be excited about here almost every year.",
			],
			careful: [
				"{Haul} are a meaningful return, and they give us several ways to build from here.",

				"{Haul} give us options through {haulTo}, and we value that.",
				"We were able to secure {haul}, which puts us in a much stronger position over the long term.",
			],
			blunt: [
				"{HaulBy} offered {haul}. We said yes.",
				"{Haul} is a lot of chances.",

				"We got {haul}. That's how you rebuild.",
				"{Haul}. We'll take that every time.",
			],
			numbers: [
				"{Haul}, the last of them in {haulTo}. You don't hit on every pick, so you want as many as you can get.",
				"{Haul} running through {haulTo} is a bet on what {haulBy} will look like by then, and we like our side of it.",
				"It's {haul}. We only need one or two of them to turn into somebody.",
			],
			hoops: [
				"You're always one good draft away from looking like geniuses, and {haul} give us a few cracks at it.",

				"Our scouts have a lot of work ahead of them with {haul}, and they're thrilled about it.",
				"You need great players to win, and the draft is where most teams find them. Now we have {haul} to try with.",
			],
		},
	},
	{
		id: "firstGot",
		part: "got",
		weight: (s) => yes(s.firstsIn.length === 1, s.kid ? 1.6 : 2.3),
		lines: {
			plain: [
				"{First} fits where we are as a team right now.",

				"{First} gives us another chance to find a young player to build with.",
				"Getting {first} was the key for us.",
			],
			warm: [
				"{First} gives our fans, and our scouts, something to look forward to.",
			],
			careful: [
				"{First} was an important component of this from our side.",
				"We were pleased to be able to add {first}, which helps us in the draft or in another trade.",
			],
			blunt: [
				"{First}. That's what we were after.",
				"We wanted {first}, and we got it.",
			],
			numbers: [
				"{First} costs very little against the cap, and it's an asset every team in the league wants.",
			],
			hoops: [
				"Give our scouts {first} and I like our chances of finding somebody.",
			],
		},
	},
	{
		id: "kid",
		part: "got",
		about: "kid",
		weight: (s) => yes(s.kid, s.firstsIn.length >= 2 ? 1.9 : 2.7),
		lines: {
			plain: [
				"We think {kid} can be a big part of what we're building.",

				"{kid} is {kidAge}, and we think {he} has a lot of growth ahead.",
				"We like {kid}. {He}'s {kidAge} and still getting better.",
				"{kid} is somebody we've wanted, and {he}'s going to get a chance to play here.",
			],
			warm: [
				"{kid} is going to get every chance to grow here, and we're going to enjoy watching it.",

				"{kid} is {kidYO} we're excited to get to know.",
				"I'd tell our fans to get to know {kid}. {He}'s {kidAge}, and we think they're going to like {him}.",
			],
			careful: [
				"{kid} is {kidAge} and still early in {his} development, which suits where we are.",

				"{kid} was central to this for us. {He}'s {kidAge}, and we intend to give {him} time.",
				"We think highly of {kid}, and we're glad to have {him} here.",
			],
			blunt: [
				"{kid} is the reason we said yes.",

				"We wanted {kid}. That was the deal.",
				"{kid} is {kidAge}. {He} plays here now, and {he}'ll play a lot.",
			],
			numbers: [
				"{kid} is {kidAge}. If {he} develops the way we expect, that's the part of this trade people will remember.",
				"There was no version of this without {kid}. {He}'s {kidAge}, and that's the age we're shopping for.",
			],
			hoops: [
				"{kid} is {kidAge} and plays like it sometimes. We'll live with that, because we like where it's headed.",

				"{kid} needs minutes more than anything, and we've got minutes.",
				"We think there's a lot more in {kid} than {he}'s been able to show so far.",
			],
		},
	},
	{
		id: "kids",
		part: "also",
		about: "kid2",
		weight: (s) => yes(s.kid2, 1.7),
		lines: {
			plain: ["{kid2} is {kid2Age}, and we see a future for {him} here too."],
			warm: [
				"{kid2} is just as much a part of this for us. We're lucky to get both of them.",
			],
			careful: [
				"{kid2} is also a player we've liked for some time, and we'll be patient with {him}.",
			],
			blunt: ["And we got {kid2}, who's {kid2Age}. That's two."],
			numbers: [
				"Add {kid2}, who's {kid2Age}, and we've got two real chances to develop somebody.",
			],
			hoops: [
				"{kid2} and {kid} can grow up playing together, and that counts for something.",
			],
		},
	},
	{
		id: "helper",
		part: "also",
		about: "helper",
		weight: (s) => yes(s.helper, s.better ? 2.5 : 1.4),
		lines: {
			plain: [
				"{helper} can help us right away.",
				"{helper} will step into our rotation.",
			],
			warm: [
				"We're happy to have {helper}, who's going to play real minutes for us.",
			],
			careful: ["{helper} gives us a dependable option in the meantime."],
			blunt: ["{helper} can play, and we need players."],
			numbers: ["{helper} covers a good part of the minutes we just gave up."],
			hoops: [
				"{helper} knows how to play, and that helps young players more than anything we could tell them.",
			],
		},
	},
	{
		id: "back",
		part: "got",
		about: "inn",
		weight: (s) => yes(s.inn && !s.kid && !s.helper && s.rostered, 1.7),
		lines: {
			plain: [
				"{inn} comes here with a chance to earn a role.",
				"{inn} gives us another player to work with.",
			],
			warm: [
				"We're looking forward to getting {inn} here and seeing where {he} fits.",
			],
			careful: [
				"We'll take some time to see how {inn} fits into what we're doing.",
			],
			blunt: [
				"{inn} will get minutes. What {he} does with them is up to {him}.",
			],
			numbers: [
				"{inn} takes up some of the minutes, and we'll see from there.",
			],
			hoops: [
				"{inn} can play a role for us while we figure out what this team is going to be.",
			],
		},
	},
	{
		id: "filled",
		part: "got",
		weight: (s) => yes(s.better && s.filled >= 2, 2.6),
		lines: {
			plain: [
				"We were able to fill more than one need, and that was the appeal.",
			],
			warm: [
				"We gave up one very good player and got real help in more than one place.",
			],
			careful: [
				"The opportunity to address several spots at once was what drew us to this.",
			],
			blunt: ["We had more than one hole. This filled more than one."],
			numbers: [
				"One spot in the rotation got weaker and more than one got stronger. We'll take that.",
			],
			hoops: [
				"We can go deeper into our bench now without holding our breath.",
			],
		},
	},
	{
		id: "seconds",
		part: "also",
		weight: (s) => yes(s.slots.seconds, 0.8),
		lines: {
			plain: ["We were able to add {seconds} as well."],
			careful: [
				"We also value getting {seconds}, which can be overlooked in a deal like this.",
			],
			blunt: ["We got {seconds} too. Every bit helps."],
			numbers: [
				"We also picked up {seconds}, and that's a cheap way to take a chance on somebody.",
			],
			hoops: ["Our scouts like having {seconds} to work with, too."],
		},
	},
	{
		id: "stock",
		part: "next",
		weight: (s) => yes(s.slots.stock && s.firstsIn.length > 0, 1.8),
		lines: {
			plain: ["We now have {stock}."],
			warm: [
				"We have {stock} now, and we plan to make this city proud with them.",
			],
			careful: [
				"That leaves us with {stock}, and we intend to be thoughtful about how we use them.",
			],
			blunt: ["That's {stock}. We're not done."],
			numbers: [
				"That puts us at {stock}. At some point that stops being a pile of picks and becomes a team, or a trade for a star.",
				"All told, we hold {stock}.",
			],
			hoops: [
				"With {stock}, we can be in on any player who comes available, or draft our own.",
			],
		},
	},
];

// ---- What either could say -------------------------------------------------

const EITHER: readonly Point[] = [
	{
		id: "years",
		part: "people",
		about: "out",
		weight: (s) =>
			yes(
				s.kind !== "small" &&
					s.slots.outYears &&
					(s.outGood || s.teamYears >= 6),
				1.5 + 0.1 * s.teamYears,
			),
		lines: {
			plain: [
				"{out} gave us {outYears} seasons, and we're grateful for that.",
				"{out} was here {outYears} seasons. That's a long time in this league.",
			],
			warm: [
				"We want to thank {out} for {his} {outYears} seasons here. {He}'ll always be welcome in this building.",
				"We drafted {out} {drafted}. {OutYears} seasons later, {he} leaves with our thanks.",
				"{OutYears} seasons is a big part of somebody's life, and {out} gave those to us.",
			],
			careful: [
				"{out} spent {outYears} seasons with us, and {he} has our respect and our thanks.",
				"Trading {out} after {outYears} seasons together was a difficult call, and not one we made quickly.",
			],
			blunt: [
				"{OutYears} seasons here. {out} earned a thank you, so thank you.",
			],
			numbers: [
				"{out} was here for {outYears} seasons, and most players never get that with one team.",
			],
			hoops: [
				"{out} played {outYears} seasons for us, and there aren't many people here who remember this team without {him}.",
			],
		},
	},
	{
		id: "drafted",
		part: "people",
		about: "out",
		weight: (s) => yes(s.slots.drafted && s.outGood, 1.4),
		lines: {
			plain: [
				"We drafted {out} {drafted}, so this isn't just business for us.",
			],
			warm: [
				"We took {out} {drafted} and got to watch {him} grow up here. That part's hard.",
			],
			careful: [
				"Having drafted {out} {drafted}, we have a real attachment to {him}, and we wish {him} well.",
			],
			blunt: ["We drafted {out}. It still had to be done."],
			numbers: [
				"We drafted {out} {drafted}, and {he} gave us more than most picks in that spot ever do.",
			],
			hoops: [
				"We drafted {out} {drafted} and taught {him} how we play. Now somebody else gets the benefit.",
			],
		},
	},
	{
		id: "ring",
		part: "people",
		about: "out",
		weight: (s) => yes(s.slots.ring, s.slots.rings ? 2.8 : 2.4),
		lines: {
			plain: [
				"{out} helped us win a championship in {ring}, and nobody here will forget that.",
			],
			warm: [
				"{out} is a champion here. What {he} did in {ring} is going to be talked about in this city for a long time.",
				"{out} won {rings} championships here. There's no good way to say goodbye to that.",
			],
			careful: [
				"{out} was part of our {ring} championship, and that will always mean something to this organization.",
			],
			blunt: ["{out} won here in {ring}. {He} doesn't owe us anything."],
			numbers: [
				"Very few players win a championship with a team. {out} did it with us in {ring}.",
			],
			hoops: [
				"We don't win in {ring} without {out}, and everybody who was here knows it.",
			],
		},
	},
	{
		id: "movedToo",
		part: "next",
		about: "moved",
		weight: (s) => yes(s.kind === "seller" && s.slots.movedWhen, 2),
		lines: {
			plain: ["It's the same thinking as when we traded {moved} {movedWhen}."],
			warm: [
				"Between this and trading {moved} {movedWhen}, we've asked a lot of our fans, and we know it.",
			],
			careful: [
				"This is consistent with the direction we set when we moved {moved} {movedWhen}.",
			],
			blunt: ["We traded {moved} {movedWhen}. This is the next step."],
			numbers: [
				"Once we moved {moved} {movedWhen}, going halfway stopped making sense.",
			],
			hoops: [
				"Once {moved} was gone {movedWhen}, we were always going to look at the rest of the roster differently.",
			],
		},
	},
	{
		id: "addedToo",
		part: "next",
		about: "added",
		weight: (s) => yes(s.kind === "buyer" && s.slots.addedWhen, 2),
		lines: {
			plain: ["We got {added} {addedWhen}, and we weren't finished."],
			warm: [
				"Adding {added} {addedWhen} lifted everybody here, and we wanted to build on it.",
			],
			careful: ["This builds on what we started with {added} {addedWhen}."],
			blunt: ["{added} {addedWhen}, and now this. We're serious."],
			numbers: [
				"Bringing in {added} {addedWhen} changed what we could be, and it made the next move worth more.",
			],
			hoops: [
				"Since {added} got here {addedWhen}, we've had a better idea of what this team needed next.",
			],
		},
	},
	{
		id: "talked",
		part: "next",
		weight: (s) => yes(s.slots.talked, 1.7),
		lines: {
			plain: [
				"This wasn't the first time we'd talked with {talked} about it, and this time we got there.",
			],
			warm: [
				"We've gone back and forth with {talked} on this for a while, and they were good to work with.",
			],
			careful: [
				"These conversations with {talked} had been going on for some time before we found something that worked for both teams.",
			],
			blunt: ["We'd been at this with {talked} for a while. It got done."],
			numbers: [
				"We've been apart with {talked} on this before. The price finally met in the middle.",
			],
			hoops: [
				"{Talked} knew what they wanted and so did we. It just took more than one try.",
			],
		},
	},
	{
		id: "deadline",
		part: "next",
		weight: (s) => yes(s.deadline && s.kind !== "small", 0.9),
		lines: {
			plain: ["With the deadline coming, it was time to decide."],
			warm: [
				"The deadline is hard on players and families, and we try to remember that.",
			],
			careful: ["The deadline has a way of bringing conversations into focus."],
			blunt: ["The deadline was coming. We weren't going to wait and hope."],
			numbers: [
				"Prices move around a lot this close to the deadline, and we liked this one.",
			],
			hoops: [
				"Getting it done before the deadline gives us time to practice together, and that matters.",
			],
		},
	},
];

// ---- Deals with a kind of their own ----------------------------------------

const ROOM: readonly Point[] = [
	{
		id: "room",
		part: "why",
		about: "out",
		weight: () => 3,
		lines: {
			plain: [
				"Moving {out}'s contract gives us the cap room to be active in free agency.",
				"We wanted cap room this summer, and trading {out} is how we got there.",
			],
			warm: [
				"We hated to do it to {out}, but the cap room gives us a chance to do something big for this team.",
			],
			careful: [
				"This was about flexibility. Clearing {out}'s salary creates cap room we believe we can use well.",
			],
			blunt: ["We needed cap room. {out}'s contract was in the way."],
			numbers: [
				"{out} is owed {outOwed}. As cap room, we think that goes further in free agency.",
			],
			hoops: [
				"There are free agents who can help this team, and we needed the cap room to go talk to them.",
			],
		},
	},
];
const PLACE: readonly Point[] = [
	{
		id: "place",
		part: "why",
		about: "out",
		weight: () => 3,
		lines: {
			plain: [
				"We had more players than roster spots, and we'd rather find {out} a team than release {him}.",
			],
			warm: [
				"We ran out of roster spots, and we wanted {out} to land somewhere instead of being let go.",
			],
			careful: [
				"With more players than roster spots, we felt a trade was a better outcome for {out} than being released.",
			],
			blunt: [
				"Too many players, not enough roster spots. {out} was the one who moved.",
			],
			numbers: [
				"We were over on roster spots. Releasing {out} would have meant paying {outOwed} for nothing.",
			],
			hoops: [
				"We didn't have roster spots for everybody who can play, and {out} can still play.",
			],
		},
	},
];
const CLEARED: readonly Point[] = [
	{
		id: "sweetener",
		part: "price",
		weight: (s) => yes(s.slots.paid, 2),
		lines: {
			plain: [
				"It took {paid} to get it done, and we thought that was reasonable.",
			],
			careful: [
				"We included {paid} to make it work, which we were comfortable with.",
			],
			blunt: ["It cost us {paid}. Fine."],
			numbers: [
				"Giving up {paid} was the price of getting there, and it was a small one next to what it opens up.",
			],
		},
	},
];
const PICKS: readonly Point[] = [
	{
		id: "up",
		part: "why",
		weight: (s) => yes(s.kind === "up", 3),
		lines: {
			plain: [
				"We liked what was there at {upTo} and didn't want to leave it to chance.",
			],
			warm: [
				"Our scouts felt strongly about somebody, and we wanted to go get {upTo} for them.",
			],
			careful: [
				"We felt that moving to {upTo} gave us access to a level of player we wouldn't have had.",
			],
			blunt: ["We wanted {upTo}. We went and got it."],
			numbers: [
				"In this draft there's a drop after a certain point, and {upTo} is on the right side of it.",
			],
			hoops: [
				"There's a player we want, and {upTo} is where you have to be to get that kind of player.",
			],
		},
	},
	{
		id: "upCost",
		part: "price",
		weight: (s) => yes(s.kind === "up", 2),
		lines: {
			plain: [
				"It cost us {paid} to move up, and we were comfortable with that.",
			],
			careful: ["It took {paid}, and we felt that was appropriate."],
			blunt: ["We paid {paid} for it."],
			numbers: [
				"Giving up {paid} is about the going rate for a jump like that.",
			],
		},
	},
	{
		id: "down",
		part: "why",
		weight: (s) => yes(s.kind === "down", 3),
		lines: {
			plain: [
				"We thought we could move off {downFrom} and still come out ahead.",
			],
			warm: [
				"We had several players we liked about the same, so we didn't need to be at {downFrom} to get one.",
			],
			careful: [
				"Moving back from {downFrom} allowed us to add value while staying in range of players we like.",
			],
			blunt: ["Nobody at {downFrom} was worth more than what we got for it."],
			numbers: [
				"We had a group of prospects graded close together, and at {downFrom} that means you should listen to offers.",
			],
			hoops: [
				"There's more than one player in this draft we like, and we didn't have to be at {downFrom} to get one.",
			],
		},
	},
	{
		id: "downGot",
		part: "got",
		weight: (s) => yes(s.kind === "down", 2),
		lines: {
			plain: ["With {gotPicks}, we have more ways to add talent."],
			careful: ["We're pleased with {gotPicks} in return."],
			blunt: ["We got {gotPicks}. Good."],
			numbers: [
				"We think {gotPicks} will do more for us than the one we gave up.",
			],
		},
	},
	{
		id: "picks",
		part: "why",
		weight: (s) => yes(s.kind === "picks", 3),
		lines: {
			plain: [
				"We felt {gotPicks} fit our timeline better than what we gave up.",
			],
			warm: [
				"It's not the kind of trade that sells tickets, but getting {gotPicks} helps with what we're trying to do.",
			],
			careful: [
				"This was about timing. We thought {gotPicks} would line up better with our plans.",
			],
			blunt: [
				"We'd rather have {gotPicks}. {They} would rather have the other side. Everybody's happy.",
			],
			numbers: [
				"A pick is worth different things to different teams depending on when it lands. We'd rather have {gotPicks}.",
			],
			hoops: [
				"We looked at when we'll need young players, and that's why we wanted {gotPicks}.",
			],
		},
	},
];
const SMALL: readonly Point[] = [
	{
		id: "fewMinutes",
		part: "why",
		about: "out",
		weight: (s) => yes(s.bench && !s.burden && (s.out?.use ?? -1) >= 0, 2.6),
		lines: {
			plain: [
				"There weren't many minutes here for {out}, and this gives {him} a fresh start.",
				"{out} wasn't going to play much for us, so this made sense for both teams.",
			],
			warm: [
				"{out} kept working even when the minutes weren't there, and we hope {he} gets a real chance now.",
			],
			careful: [
				"We didn't see a clear path to playing time for {out}, and we wanted to do right by {him}.",
			],
			blunt: ["{out} wasn't playing here. {He} might there."],
			numbers: [
				"{out} was behind a few people on our depth chart, and that wasn't about to change.",
			],
			hoops: [
				"{out} needs to play to get better, and we couldn't offer {him} that.",
			],
		},
	},
	{
		id: "smallBurden",
		part: "why",
		about: "out",
		weight: (s) => yes(s.burden, 3),
		lines: {
			plain: [
				"{out} is owed {outOwed}, and moving that contract gives us more flexibility.",
			],
			warm: [
				"We appreciate {out}. {His} contract didn't fit anymore, and that's on us, not {him}.",
			],
			careful: [
				"With {out} owed {outOwed}, this gives us more room to work with.",
			],
			blunt: ["This was about {out}'s contract."],
			numbers: [
				"{out} is owed {outOwed}. Not having that on the books is the point of this trade.",
			],
			hoops: [
				"{out}'s contract was bigger than {his} role here, and that's hard on everybody.",
			],
		},
	},
	{
		id: "margins",
		part: "why",
		weight: () => 1.6,
		lines: {
			plain: [
				"We had a spot, we saw somebody we liked, and we did it.",

				"This is a small move, but we think it helps us.",
				"It won't lead the news, but we think we're a little better for it.",
			],
			warm: [
				"It won't get a parade, but we work on these just as hard as the big ones.",
				"Not every trade is a big one. We care about the last spots on this roster too.",
			],
			careful: [
				"It's a modest move, and one we think makes sense for us.",
				"We're always looking for ways to improve the roster, even at the margins.",
			],
			blunt: [
				"It's a depth move. That's all it is.",
				"Small trade. We liked our side of it.",
			],
			numbers: [
				"You make enough of these small ones and they start to add up.",
			],
			hoops: [
				"Somebody at the end of the bench always ends up playing a big game for you before the year's out.",
			],
		},
	},
	{
		id: "smallIn",
		part: "who",
		about: "inn",
		weight: (s) => yes(s.inn, s.rostered ? 2.2 : 1.2),
		lines: {
			plain: [
				"{inn} gives us some depth.",
				"We think there's a spot on our bench for {inn}.",
			],
			warm: [
				"We're glad to give {inn} a spot here, and we'll see what {he} can do with it.",
			],
			careful: [
				"We've kept an eye on {inn}, and we're happy to have a closer look.",
				"{inn} gives us another option, and we'll see where {he} fits.",
			],
			blunt: [
				"We needed another player. {inn} is one we like.",
				"{inn} will have to earn {his} minutes. {He}'ll get the chance.",
			],
			numbers: [
				"{inn} came at a low cost, and we think there's a little more there than people see.",
			],
			hoops: [
				"{inn} gives us another body for practice and somebody we can trust in a pinch.",
				"{inn} can give us a few minutes when we need them.",
			],
		},
	},
	{
		id: "smallKid",
		part: "who",
		about: "inn",
		weight: (s) => yes(s.inn && s.inn.age <= 24 && s.inn.growth >= 3, 2.5),
		lines: {
			plain: [
				"{inn} is {innAge}, and we'd like to see what {he} can become here.",
			],
			warm: [
				"{inn} is {innYO} who needed somebody to believe in {him}, and we're happy to be that.",
			],
			careful: [
				"{inn} is {innAge}, and we'll bring {him} along at the right pace.",
			],
			blunt: ["{inn} is {innAge}. Low risk. Let's find out."],
			numbers: [
				"{inn} is {innAge}, and it cost us very little to find out how good {he} can be.",
			],
			hoops: [
				"{inn} is {innAge} with some things to work on, and we've got people who are good at that.",
			],
		},
	},
	{
		id: "smallPicks",
		part: "got",
		weight: (s) => yes(s.slots.gotPicks, 2),
		lines: {
			plain: [
				"We also add {gotPicks}.",
				"It's worth it to us to have {gotPicks}.",
			],
			careful: ["We were glad to add {gotPicks} as part of it."],
			blunt: ["We got {gotPicks} out of it."],
			numbers: ["Getting {gotPicks} was the piece of this we were after."],
			hoops: ["Our scouts will be happy with {gotPicks}."],
		},
	},
	{
		id: "smallYears",
		part: "people",
		about: "out",
		weight: (s) => yes(s.slots.outYears, 2.2),
		lines: {
			plain: [
				"{out} was here {outYears} seasons, and we thank {him} for them.",
			],
			warm: [
				"{out} gave us {outYears} seasons, and we're going to miss having {him} around.",
			],
			careful: ["We're thankful to {out} for {outYears} seasons of work here."],
			blunt: ["{out} put in {outYears} seasons here. We appreciate it."],
			hoops: [
				"{out} was here {outYears} seasons, and you notice when somebody like that isn't in the gym.",
			],
		},
	},
];

export const POINTS: Record<Story["kind"], readonly Point[]> = {
	buyer: [...BUYER, ...EITHER],
	seller: [...SELLER, ...EITHER],
	room: [...ROOM, ...CLEARED, ...EITHER.filter((p) => p.part === "people")],
	place: [...PLACE, ...CLEARED, ...EITHER.filter((p) => p.part === "people")],
	up: PICKS,
	down: PICKS,
	picks: PICKS,
	small: [...SMALL],
};
