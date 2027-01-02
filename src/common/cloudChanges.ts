// WHAT'S CHANGED in this game, newest first - shown once to everybody, the
// first time they load it after (see checkCloudChanges). Every update adds
// one: a number one past the last, the day, and what changed in a sentence
// or two, the way the league will want to hear it. (`quiet`: taken back out
// - its number kept, so the next one is still one past it, and never shown.)
//
// Nothing but the list in this file: it is fetched as data and let go of once
// read, not held as a script for as long as the game is open - 9 MB of a
// phone's memory (see dataFiles.ts in tools/lib/rolldownPlugins).
import type { CloudChange } from "./unseenChanges.ts";

export const CLOUD_CHANGES: CloudChange[] = [
	{
		n: 2652,
		date: "2027-01-02",
		text: "Listed weight now counts in how players move in 3D games. When two players meet, the heavier one gives less ground, leans less and takes less of the hit, and a big man backs a lighter one down faster. Players over 215 pounds also start, stop and turn a little less sharply, as they do in the NBA.",
	},
	{
		n: 2651,
		date: "2027-01-02",
		text: "Every player's body in 3D games now has as much to it as his listed weight says. Light players used to be drawn too thin and the heaviest too thick, some of them as much as 25 pounds off. Chests, hips and thighs are also as deep front to back as a real player's.",
	},
	{
		n: 2650,
		date: "2027-01-02",
		text: "Passes over a defender in 3D games now go over him: the passer lets the ball go from up over his head, as high as in the NBA, where it often went by the defender at face height before. The best passer on the floor also runs more of his team's offense, above all after a basket.",
	},
	{
		n: 2649,
		date: "2027-01-02",
		text: "On iPhones, the game now clears out memory that simming leaves behind, right after you sim and again as a 3D game starts. That leaves more room for the 3D, so the page is less likely to crash and reload during a game.",
	},
	{
		n: 2648,
		date: "2027-01-02",
		text: "Heads in 3D games are now the size of real ones. They were drawn a quarter bigger than life. Necks are as thick as a real player's too, and long hair falls to fit. That goes for everybody: players, benches, coaches and referees.",
	},
	{
		n: 2647,
		date: "2027-01-02",
		text: "Every pass in a 3D game is now decided by the game itself: who brings the ball up, who it swings to, and who sets up a shot, hit or miss. You also see defenders switch men when the game has them switch.",
	},
	{
		n: 2646,
		date: "2027-01-02",
		text: "CPU teams no longer hand out second-round picks like candy. A second that could land early costs more than a late one, one from a future draft counts as if it could land early, and the fewer a team has left, the more it wants for the next one. A late first is never worth less than an early second.",
	},
	{
		n: 2645,
		date: "2027-01-02",
		text: "Players' legs in 3D games give way to each other when men get tangled up, where they often went straight through. Two players also no longer end up with their heads in the same spot at a handoff.",
	},
	{
		n: 2644,
		date: "2027-01-02",
		text: "The game clock in 3D games runs at real speed far more of the time. It used to slow down or hurry about 30 times a game to keep up with the play, mostly around rebounds, steals and balls out of bounds, and now does it about 8 times. Late in a game, shots after a throw-in from the far end also take about a second longer, as they do in the NBA.",
	},
	{
		n: 2643,
		date: "2027-01-02",
		text: "Players picking the ball up off the floor in 3D games now bend over to it and come back up with it at a real man's pace. Before, they dropped onto their heels and popped back up in a blink.",
	},
	{
		n: 2642,
		date: "2027-01-02",
		text: "Tip-ins in 3D games now look like tip-ins. Players learned them from real NBA ones: up in the crowd, one hand on the ball for a blink at the rim, and back in off the glass or the iron. Before, most of them were drawn as a rebound and then a new shot.",
	},
	{
		n: 2641,
		date: "2027-01-02",
		text: "When the ball goes out of bounds in 3D games, the whistle comes as it crosses the line. Before, it blew about a third of a second too early, and players who dived for the ball could slide right through it.",
	},
	{
		n: 2640,
		date: "2027-01-02",
		text: "Dribblers in 3D games go around their defender shoulder to shoulder, like NBA players, and run straight at him less often. Players away from the ball stand a little stiller, and after a basket the ball is thrown back in a bit sooner.",
	},
	{
		n: 2639,
		date: "2027-01-02",
		text: "Simming is about 12% faster, in every league on the realistic sim.",
	},
	{
		n: 2638,
		date: "2027-01-02",
		text: "Hook shots, push shots and floaters in 3D games now look like real ones. Players learned them from 12 ordinary NBA hooks and 6 floaters: up off one foot on the run, off both feet after a turn or a stop, and a soft flip with the hand away from the defender.",
	},
	{
		n: 2637,
		date: "2027-01-02",
		text: "Every player has a man to guard now, sorted out the way NBA teams do it: big men on big men, the same man most trips, mixed up on fast breaks and after switches. Most blocks and fouls, and many of the steals, come from the man guarding you, a good defender makes his man's shots harder, and 3D games show the same matchups. Scoring and who is good at what haven't changed.",
	},
	{
		n: 2636,
		date: "2027-01-02",
		text: "Players knocked off balance in 3D games stumble on their own two feet. Before, they dropped a few inches in an instant and popped back up again.",
	},
	{
		n: 2635,
		date: "2027-01-02",
		text: "After a missed dunk in 3D games, the ball comes off the rim the way a real one does. Now and then it flew up to the rafters and hung there until the rebounder was ready.",
	},
	{
		n: 2634,
		date: "2027-01-02",
		text: "When a team wins the title in 3D games, its best player always has a teammate in his arms now. Before, he hugged the air almost half the time. After every other game, players shaking hands are really in front of each other.",
	},
	{
		n: 2633,
		date: "2027-01-02",
		text: "Dunkers in 3D games fly past beside the rim and the ball drops through the net next to them, like NBA players. Before, on about one dunk in eight they ended up right under the rim and the ball came down on their head. Their free hand no longer twitches as they let go of the ball either.",
	},
	{
		n: 2632,
		date: "2027-01-02",
		text: "Bench players in 3D games get up, walk, greet a teammate and sit back down in one smooth motion, without their hands and knees jumping from one spot to another. And a player subbed out just as a timeout is called walks to his own chair first, where now and then he used to jump several feet to another spot.",
	},
	{
		n: 2631,
		date: "2027-01-02",
		text: "Players in 3D games run the floor more like NBA players. After a steal or a rebound more of them follow the break all the way to the rim while the last man or two trail behind, a man going in for a layup comes at full speed instead of slowing down under the basket, and he runs on after he lets it go instead of standing there.",
	},
	{
		n: 2630,
		date: "2027-01-02",
		text: "Sneakers squeak as often in 3D games as on a real NBA broadcast again. Since players learned to move by themselves, more than half of the squeaks had gone missing.",
	},
	{
		n: 2629,
		date: "2027-01-02",
		text: "Fouls and turnovers now come as often as in the NBA. A game has about 5 fewer turnovers and 5 fewer free throws between the two teams, and far fewer and-ones. There are also loose-ball fouls on rebounds, goaltending, kicked balls and held balls with a jump ball, and 3D games show each of them. Scoring and who is good at what haven't changed.",
	},
	{
		n: 2628,
		date: "2027-01-02",
		text: "Floaters in 3D games are a soft push off a small hop now, as NBA players shoot them. Before, players went up almost as high as on a jump shot.",
	},
	{
		n: 2627,
		date: "2027-01-02",
		text: "Players who block a shot or tip a rebound in 3D games jump as high as they need to, and their hand is on the ball. Before, their height counted twice: shorter players flew up too high and dropped back too fast, and big men hardly left the floor.",
	},
	{
		n: 2626,
		date: "2027-01-02",
		text: "Players in 3D games finish through contact like NBA players. A man who is bumped or fouled on his way up leans back off the defender, gets the ball round him with a leg out for balance and comes down off balance, learned from real NBA finishes. Fouls on layups land as he takes off now. Before, about half of them came after the ball had already left his hand.",
	},
	{
		n: 2625,
		date: "2027-01-02",
		text: "Low fives and high fives in 3D games land palm on palm now, whatever the two players' sizes. Before, several times a game their hands went past each other, up to three quarters of a foot apart, most often between free throws.",
	},
	{
		n: 2624,
		date: "2027-01-02",
		text: "At the end of a quarter in 3D games, the five men who sit down in front of their coach have chairs under them again. Before, if there had been a timeout earlier in the game, the chairs were carried straight back to the bench and they sat on nothing. And you hear it again when a player falls to the floor.",
	},
	{
		n: 2623,
		date: "2027-01-02",
		text: "Dunkers in 3D games bring the ball up in front of the rim and throw it down over the top, the way NBA players do. Before, about six times a game the ball came up through the hoop from underneath before it was slammed.",
	},
	{
		n: 2622,
		date: "2027-01-02",
		text: "After a college game in 3D, everybody goes through the whole handshake line again. Now and then a player walked slowly across the floor instead and only joined at the end of it, past nearly all of the other team.",
	},
	{
		n: 2621,
		date: "2027-01-02",
		text: "Players in 3D games go after loose balls the way NBA players do. When a ball is knocked loose or comes off the rim onto the floor, those with a real chance at it run for it, hustlers more often than others, and pull up if somebody else gets there first. Before, nobody moved for nearly half of them.",
	},
	{
		n: 2620,
		date: "2027-01-02",
		text: "In 3D games players now get to each kind of shot the way NBA players do. Floaters come at the end of a drive, on the move, where about one in five used to go up from a standstill. Hooks start from a slower move near the basket, fadeaways drift away from it, and layups have a real run to the rim.",
	},
	{
		n: 2619,
		date: "2027-01-02",
		text: "Referees, coaches, dancers and bench players in 3D games move smoothly now. A referee catches the ball, holds it and passes it on without his arms jumping to another spot, and coaches turn and walk back to their spot instead of sliding or spinning round.",
	},
	{
		n: 2618,
		date: "2027-01-02",
		text: "Players in 3D games land on their legs now. Coming down from a contest, a rebound or a shot, they bend into the landing and come back up out of it. Before, they stopped dead at the floor or popped back up off it.",
	},
	{
		n: 2617,
		date: "2027-01-02",
		text: "Players in 3D games run, cut and slide without a hitch now. Before, every player checked in his stride for a split second about every 2.7 seconds.",
	},
	{
		n: 2616,
		date: "2027-01-02",
		text: "Ball handlers in 3D games protect the ball from their defender like NBA players do. With a man on them they dribble it back beside their hip, on the side away from him, and turn their body between him and the ball. They used to hold it out in front of them whoever was there, and a last crossover before a shot often got lost, so the ball ended up on the defender's side.",
	},
	{
		n: 2615,
		date: "2027-01-02",
		text: "Blocked shots in 3D games have the blocker's hand on the ball now, and fouls are a hand or a body on the player who was fouled. Before, about half the blocks missed the ball by half a foot or more, and two or three times a game a foul was called on somebody who hadn't touched anyone, once from the other end of the floor.",
	},
	{
		n: 2614,
		date: "2027-01-02",
		text: "Passes in 3D games go around defenders now, not through them. Players look for the open man the way NBA players do, and throw fewer passes across the whole floor. Players also stay out of each other better: heads and shoulders overlap about half as often when they crowd together.",
	},
	{
		n: 2613,
		date: "2027-01-02",
		text: "Spin moves in 3D games turn all the way round like a real player's now. Before, most of them flipped the body round in a frame or two, and some never got all the way round. The ball stays in his hand through the spin, and he comes out of it dribbling into his other hand.",
	},
	{
		n: 2612,
		date: "2027-01-02",
		text: "Turnovers now say what happened, about as often as in the NBA: a pass picked off or thrown away, the ball poked loose, a travel, a charge, an illegal screen, a step out of bounds, over and back, three seconds or the shot clock. 3D games show that same play, near the spot where it happened, and throw-ins go to the players an NBA team would use. Charges and illegal screens also count as fouls on the player. How often each player turns it over hasn't changed.",
	},
	{
		n: 2611,
		date: "2027-01-02",
		text: "Players in 3D games push up off the floor for a rebound, a shot or a contest the way real ones do, rolling up onto their toes. About nine times a game, one used to be lifted 2 to 5 inches in a single frame as he left the floor.",
	},
	{
		n: 2610,
		date: "2027-01-02",
		text: "Dunkers in 3D games get their hands on the rim again. They throw it down, grab the iron and let go as quickly as NBA players do, and now and then one hangs on it for a moment. Before, most of them came down hardly touching it.",
	},
	{
		n: 2609,
		date: "2027-01-02",
		text: "A loose ball in a 3D game always falls and bounces as fast as a real one. When it was about to go out of bounds it could drop to the floor up to three times too fast.",
	},
	{
		n: 2608,
		date: "2027-01-02",
		text: "A defender in a 3D game no longer disappears for a second or two after a shooter bumps him back. He rocks back on his heels and stays in the play.",
	},
	{
		n: 2607,
		date: "2027-01-02",
		text: "Players in 3D games have real NBA bodies now. Shoulders sit higher, trunks and forearms are longer, and necks, hips and feet are slimmer, all measured off real players. Heads are a quarter bigger than real ones so faces still read from the TV camera. Shots, dribbles, catches, dunks, falls and sitting on the bench were fitted to the new bodies.",
	},
	{
		n: 2606,
		date: "2027-01-02",
		text: "Three-pointers in 3D games are taken from behind the line now, both feet, in the NBA and in college. Before, about one in thirteen went up with a toe on it or inside it.",
	},
	{
		n: 2605,
		date: "2027-01-02",
		text: "Arms and legs in 3D games jump to another spot in a single frame only about a third as often as before. Every hand, elbow, foot and knee now has weight: it swings over to where it is going the way a real one does, also when a player grabs the ball, lets go of it, lands, or bumps into somebody.",
	},
	{
		n: 2604,
		date: "2027-01-02",
		text: "When a miss goes out of bounds in a 3D game, it now always goes out off a player of the team that loses the ball. About one in four used to go off the wrong team, or change direction in the air with nobody near it.",
	},
	{
		n: 2603,
		date: "2027-01-02",
		text: "Overtime tip-offs in 3D games look right. The referee holding the ball during the break walks out to center court with it, waits there and tosses it up. The ball used to jump across the floor to another referee, who was often still walking in when he threw it. Referees also step round players standing in their way instead of getting stuck behind them.",
	},
	{
		n: 2602,
		date: "2027-01-02",
		text: "Players in 3D games finish around the rim more like NBA players. Layups, finger rolls and reverses are learned from 28 more real finishes: longer last steps, the knee driving up, the whole body stretched out toward the rim, and less time between the last dribble and the shot. Most are everyday finishes. The wild ones, like a double clutch or a turn in the air, show up about once every two games.",
	},
	{
		n: 2601,
		date: "2027-01-02",
		text: "After a game-winner at the horn in a 3D game, the TV now cuts from the winners to a beaten player taking it in, then back to the whole team all over the man who hit it. Before, it often stayed on the winners and never showed the other side.",
	},
	{
		n: 2600,
		date: "2027-01-02",
		text: "Players in 3D games have momentum now. They slow down before they turn back and build up speed from a standstill, as hard as NBA players do and no harder, where they used to change speed in an instant now and then. Nobody is moved over a few feet in the middle of a run anymore either.",
	},
	{
		n: 2599,
		date: "2027-01-02",
		text: "Rebounds in the Realistic sim depend on the miss, like the NBA's. The offense gets back over a third of missed layups and two in five blocked shots, about a quarter of missed threes and one in nine missed free throws. It used to be about a quarter of everything. Shooters at the rim grab far more of their own misses, the ball takes an NBA moment to come down, and the shot clock goes to 14 after an offensive rebound. Good players are as good as before, and the Original sim is unchanged.",
	},
	{
		n: 2598,
		date: "2027-01-02",
		text: "The game clock in 3D games slows down far less on fast breaks and put-backs: players are off up the floor as early as NBA players, and go right up with a pass caught near the rim. Passes travel at NBA speed, go up over a defender in the way instead of past his chest, and far fewer are thrown all the way across the floor.",
	},
	{
		n: 2597,
		date: "2027-01-02",
		text: "Players in 3D games run in to dunk as fast as NBA players do. They start from farther out, hit the rim at full pace with more room around them, and carry on past the man they dunk on, where one dunker in four used to stop dead in the air.",
	},
	{
		n: 2596,
		date: "2027-01-02",
		text: "Players' arms in 3D games hardly ever go through somebody else's body any more: an arm that swings into a man is stopped by him and slides round him. Arms and legs also snap to another spot less than half as often. A hand no longer stretches after the ball past the length of the arm, and a foot takes its time going round the other leg.",
	},
	{
		n: 2595,
		date: "2027-01-02",
		text: "Players in 3D games lose their feet as often as NBA players do, about 38 times a game instead of 5. Hard contact at the rim, on the boards or in the open floor can put a man down, and a stronger man is harder to knock over. They fall the way real men do, filmed off real games: hands and hips take the floor, and they get up at their own pace.",
	},
	{
		n: 2594,
		date: "2027-01-02",
		text: "Substitutes in 3D games check in like real ones. They walk over to the scorer's table, turn round, take a knee with their arms resting on it, get back up, pull off the warm-up top and step onto the floor. Each step used to happen in an instant. Players coming off settle in at their chair the same way.",
	},
	{
		n: 2593,
		date: "2027-01-02",
		text: "Players in 3D games step round each other instead of running through each other. Two men about to meet each give way by half a step, as much as NBA players do on real tracking data, so there are far fewer bodies, arms and legs through one another.",
	},
	{
		n: 2592,
		date: "2027-01-02",
		text: "Substitutions and timeouts now go like the NBA's. Players get real turns on the floor, about seven minutes at a time, instead of somebody changing at nearly every whistle, and the starters open both halves together. Each team has seven timeouts: coaches call one to stop a run, and there are TV timeouts too. College teams have four, with TV timeouts on top. How good everybody is hasn't changed.",
	},
	{
		n: 2591,
		date: "2027-01-02",
		text: "Key Plays in 3D fast forward from one play to the next far more smoothly on phones. The picture used to freeze on the way, for up to three seconds at worst, while the bench was worked out in full detail for every substitution it passed. And where the next play starts is made ready sooner.",
	},
	{
		n: 2590,
		date: "2027-01-02",
		text: "Dunkers in 3D games land like real ones. The jump carries them on under the rim and past it, they come down on the move and take the steps NBA players take after a dunk or a layup, and the ball drops out of the net beside them instead of through them.",
	},
	{
		n: 2589,
		date: "2027-01-02",
		text: "CPU teams now make three-team trades with each other. When the team that wants a player most can't buy him, because the salary cap won't let it or it has nothing his team wants, it can bring in a third team that can help. All three have to come out better, as in any other trade, so expect a few a season. The Trade Summary has all three teams' reasons.",
	},
	{
		n: 2588,
		date: "2027-01-02",
		text: "After a basket in 3D games, the player who takes the ball out of the net no longer jumps across the floor to get there in time. The throw-in waits until he has run over and picked the ball up.",
	},
	{
		n: 2587,
		date: "2027-01-02",
		text: 'On the Trade page, "Make it fit the salary cap" is now a small $ on the right side of the "What would make this deal work?" button. Press the $ and it finds what gets the CPU teams to say yes and fits the salary cap, all in one click, with a third team if it takes one. Between league mates, the $ makes the trade fair and fits it under the cap.',
	},
	{
		n: 2586,
		date: "2027-01-02",
		text: "Teams in 3D games move the ball at an NBA pace. Players catch it and pass or shoot right away about as often as NBA players do, where they used to hold it too long, so there are about 15 passes a minute instead of 13. The player with the ball also no longer lurches as he picks it up or crosses over.",
	},
	{
		n: 2585,
		date: "2027-01-02",
		text: "The \"Make it fit the salary cap\" button on the Trade page can now bring in a third team. It only looks for one when the teams already in the trade can't make it fit. Every CPU team still has to say yes, and a league mate's team is never pulled in. Don't like the team it found? Hit Undo or Remove and click again: it looks for another one. Players you ruled out stay out.",
	},
	{
		n: 2584,
		date: "2027-01-02",
		text: "Defenders in 3D games get back to three-point shooters as fast as real NBA defenders do. Before, about one in three catch-and-shoot threes went up with nobody within 10 feet. Now it is about one in seven, as in the NBA.",
	},
	{
		n: 2583,
		date: "2027-01-02",
		text: "The ball in 3D games stays off the iron and the net. Dunks and layups go over the rim or round it, never up through it, a miss on a foul comes off the rim like any other miss, and rebounds knocked loose come off somebody's hand and no longer fly up into the lights.",
	},
	{
		n: 2582,
		date: "2027-01-02",
		text: 'When a trade breaks the salary cap, the Trade page now has a "Make it fit the salary cap" button. It keeps everything you picked and adds as little as it can, so the cap allows the trade and the CPU team still says yes. Take out a player it added and he is ruled out: click again and it finds another way without him. It never offers your untouchables. The Trading Block and Trade Proposals can also show only the offers that fit the cap.',
	},
	{
		n: 2581,
		date: "2027-01-02",
		text: "Players in 3D games no longer cover ground faster than anybody could run. When a team runs out the clock, nobody leaps across the floor any more. A blocked shot goes where the player who gets it can reach it, and a ball out of bounds waits until somebody gets there. Players who rebound a few steps from the rim also go straight back up instead of dribbling first.",
	},
	{
		n: 2580,
		date: "2027-01-02",
		text: "CPU teams can bring in a third team when they make you an offer. On the Trading Block, if the salary cap won't let a team pay what it would for your player, it can send part of its side to another team, which pays you instead. You see who gets what, every team stays under the cap rules, and it only shows up when it gets you more than any one team could. Mostly that's for your best players. Trade Proposals can have them too.",
	},
	{
		n: 2579,
		date: "2027-01-02",
		text: "Players in 3D games travel far less. About 26 times a game someone ran four or five steps with the ball in his hands before a shot or a pass. Now he keeps dribbling until he goes up with it or throws it, and takes the steps the NBA allows, so it is down to about 5 a game.",
	},
	{
		n: 2578,
		date: "2027-01-02",
		text: "Shots now fit the play, as in the NBA (Game Sim Engine on Realistic, and all college games). A steal or a quick rebound is a real fast break, often finished at the rim by the player who won the ball. There are more drives and threes, and about a third fewer mid-range jumpers. The same players and teams are good as before.",
	},
	{
		n: 2577,
		date: "2027-01-02",
		text: "Rebounders in 3D games now jump about as high as real ones. They reach up and go only as high as it takes to get the ball, about half a foot most times, instead of hanging a foot or two in the air. Defenders also no longer jump at a shot that is already gone or that they are too far away from.",
	},
	{
		n: 2576,
		date: "2027-01-02",
		text: "Players' arms, legs and heads in 3D games no longer snap from one place to another in an instant. They now have weight, so they swing over as fast as a real player's can. In the stretches we checked, arms now snap about a third as often as before.",
	},
	{
		n: 2575,
		date: "2027-01-02",
		text: "Players in 3D games now play the whole floor the way they learned to from real NBA games, not just the half court: the rebound, the fast break and the run back, steals, blocked shots and throw-ins all run on from one another. Players also no longer jolt as a play begins.",
	},
	{
		n: 2574,
		date: "2027-01-02",
		text: "Free throws in 3D games look like real ones now. The shooter bends his knees, leans in, rises up onto his toes and keeps his hands up to watch the ball, all in one flowing movement learned from real NBA players at the line. Jump shooters also turn to the rim sooner when they have the time.",
	},
	{
		n: 2573,
		date: "2027-01-02",
		text: '"What would make this deal work?" and "Make it fair" now work in trades of three teams or more. What a team has left to give goes to you, and what another still wants comes from that first, or else from your own players and picks. Everything you picked stays where you put it, and if a team only deals with one of the others, a small extra piece is added so the trade is allowed.',
	},
	{
		n: 2572,
		date: "2027-01-01",
		text: "Players in 3D games no longer put an arm straight through somebody to get a hand on the man behind him. With another player in the way, the arm stays down. Arms going through bodies are down by almost half.",
	},
	{
		n: 2571,
		date: "2027-01-01",
		text: "Players in 3D games no longer jump for a rebound they have no chance at. Only a player who can really get a hand to the ball goes up for it, about as often as in the NBA, and a ball knocked loose off somebody's fingertips now really comes off his hand.",
	},
	{
		n: 2570,
		date: "2027-01-01",
		text: "Fouls in 3D games are real contact now. About four times a game a foul was called with nobody touched, and a player could fall over from a hit that never reached him. Now the two players meet, and the whistle comes right after. Players also go through each other about half as often when bodies get close.",
	},
	{
		n: 2569,
		date: "2027-01-01",
		text: 'Trades can have three teams or more, up to five. On the Trade page, "Add team" puts another team in, and every player and pick says which team it goes to. Every CPU team in it has to like its own side, every league mate in it has to agree, and each team has to trade with at least two of the others, as in the NBA.',
	},
	{
		n: 2568,
		date: "2027-01-01",
		text: "The handshake line after 3D college games is walked for real. Players used to jump across the floor into their spot in line and slide along it. Now they walk over from where the game left them, go down the line shaking hands, and walk off. Players leaving the floor after any 3D game also no longer get stuck walking in place at its edge.",
	},
	{
		n: 2567,
		date: "2027-01-01",
		text: "There's a new league setting, Game Sim Engine. Every league is on Realistic: the fast breaks and putbacks you already have, and now Smart Late Game is part of it, so teams hold for the last shot, go two for one, foul late when they have to, and go to their best player in close games. Original BBGM plays games exactly the way Basketball GM does. College games are always realistic.",
	},
	{
		n: 2566,
		date: "2027-01-01",
		text: "Referees in 3D games see players coming and step out of the way. Players used to run right through them about 11 times a game. The TV camera also eases back out after the last free throw instead of swinging wide in an instant.",
	},
	{
		n: 2565,
		date: "2027-01-01",
		text: "The ball in 3D games no longer goes through players nearly as often. Passers see who is in the way and throw around or over them, and a loose or blocked ball comes off a body instead of going through it.",
	},
	{
		n: 2564,
		date: "2027-01-01",
		text: "Missed free throws in 3D games come off the rim for real. Some fell straight down through the rim, and a few even dropped through the hoop as if they had gone in.",
	},
	{
		n: 2563,
		date: "2027-01-01",
		text: "Fewer glitches in 3D games, above all after a miss. Players going up for a rebound no longer jump a second time out of the air, hang up there less, and run to the ball at a speed a person can run. Arms and legs snap from one place to another far less often, and dunkers are no longer shoved sideways as they go up.",
	},
	{
		n: 2562,
		date: "2027-01-01",
		text: "Jump shots in 3D games flow: players sink, rise and land on bent knees the way real NBA shooters do, learned from film, with no jerk going into the shot or coming down from it. Their release and wrist flick are as before.",
	},
	{
		n: 2561,
		date: "2027-01-01",
		text: "When a phone falls behind for a moment during a 3D game, the players no longer snap from one way of moving to another: they ease over.",
	},
	{
		n: 2560,
		date: "2027-01-01",
		text: "The ball in 3D games no longer shoots across the court after a miss or a rebound. Whoever tips one in is now at the rim for it, a rebounder brings the ball down before he dribbles it, a player who just caught a pass has time to put it on the floor, and a ball knocked loose goes only as fast as a hand can knock it.",
	},
	{
		n: 2559,
		date: "2027-01-01",
		text: "3D games hold on to less of your phone's memory while they play, and a long game no longer holds more and more of it: only the part of the game you are watching is kept open. Everything looks and plays the same.",
	},
	{
		n: 2558,
		date: "2027-01-01",
		text: "Players in 3D games who are up against each other now step round each other's legs instead of through them, and players who run past each other leave the room real NBA players do. Battles for position are as close as before.",
	},
	{
		n: 2557,
		date: "2027-01-01",
		text: "Watching a 3D game takes up less of a phone's memory from the opening tip on, so a phone is less likely to run short in the middle of a game. Nothing about the games themselves or how they look has changed.",
	},
	{
		n: 2556,
		date: "2027-01-01",
		text: "Players in 3D games now throw bounce passes, hand the ball off, pick up loose balls, fake shots and reach in for a steal in the same flowing movement as everything else they do, where each of those used to switch them to an older, stiffer one for a moment. A shot fake now looks like a real one: the ball goes up at a real player's pace instead of twice as fast.",
	},
	{
		n: 2555,
		date: "2027-01-01",
		text: "Players in 3D games no longer put their hands through their own legs: their arms go round their own body now, and swing as loosely as before. Players also keep moving their own way for as long as a play lasts, where all ten used to drop out of it for a moment every eight seconds or so, sometimes floating for a step.",
	},
	{
		n: 2554,
		date: "2027-01-01",
		text: "Players running in 3D games no longer hang in the air between steps: each one now makes up his mind which foot comes down next, where his legs used to lose count in the middle of a run and both feet hung over the floor. Players who walk or shuffle pick their feet up as real ones do, so their feet hardly slide any more.",
	},
	{
		n: 2553,
		date: "2027-01-01",
		text: "Players in 3D games now run with feet that stay put: a foot comes down onto its spot from above and is lifted off it, as real players' are, where it used to skim along just over the floor at both ends of a step. A planted foot slides about half as much at a run, and a third as much at a jog.",
	},
	{
		n: 2552,
		date: "2027-01-01",
		text: "Players in 3D games now speed up the way real ones do: the back leg pushes until it is all but straight and the hips rise with it, where it used to leave the floor still bent. A player who turns with the ball in his hands now turns on his planted foot, where the foot used to stay behind and bend his knee the wrong way.",
	},
	{
		n: 2551,
		date: "2027-01-01",
		text: "3D games now play whole possessions the way NBA teams do. All ten players move together from the moment a team has the ball until the shot, learned from 631 real NBA games: better spacing, fewer players bunched up in the same spot, and passes, cuts and help defense that go together. Results and box scores don't change, and games take a little less time to build.",
	},
	{
		n: 2550,
		date: "2027-01-01",
		text: "On phones that have to build a 3D game before they can show it, the game now opens once its first quarter is built, where you used to wait for the whole game. Each next quarter is built at the break. Two-minute Key Plays are built half a game at a time.",
	},
	{
		n: 2549,
		date: "2027-01-01",
		text: "Leagues take up far less room on your device, with nothing lost: saved replays about 30 times less, and past seasons' box scores about 9 times less. A league you already have is repacked bit by bit while you have it open, and you can keep playing meanwhile. Exported files are about half the size.",
	},
	{
		n: 2548,
		date: "2027-01-01",
		text: "3D: players keep a foot on the floor about as often as real players do, where they still floated along with both feet in the air for a moment. Their legs pass through each other far less when they slide, and elbows no longer fold tighter than a real arm can.",
	},
	{
		n: 2547,
		date: "2026-12-31",
		text: "3D: players push off harder when they take off from a standstill, with the back foot well behind them like real players. Runners now take real steps where they used to float over the floor for a moment, and their legs swing past each other instead of through each other.",
	},
	{
		n: 2546,
		date: "2026-12-31",
		text: "3D games are up about half a second sooner again on newer iPhones. The jerseys' names and numbers, the building, its crowd and its scoreboard are all put in place while your game is still being built, not in the black before the arena. And on any phone, a game whose opening you skip no longer sometimes waits a whole extra second.",
	},
	{
		n: 2545,
		date: "2026-12-31",
		text: "In 3D, players bend down for a loose ball in their own time, starting on their last steps to it. They used to drop to the floor faster than anybody could fall, about 70 times a game. Results don't change.",
	},
	{
		n: 2544,
		date: "2026-12-31",
		text: "The Nightly Recap's first play no longer stutters on phones. If the phone was busy while the recap got ready, its 3D picture could come only a few times a second for the next several seconds; now it is smooth again right away.",
	},
	{
		n: 2543,
		date: "2026-12-31",
		text: "In online leagues, a phone that was asleep asks who is simming before it sends anything. In its first seconds awake it went by what it knew from before, so a change made right then could still go into the middle of a league mate's sim and undo it.",
	},
	{
		n: 2542,
		date: "2026-12-31",
		text: "The Jazz's old home is in 3D: the Salt Palace in Salt Lake City, where they played from 1979 to 1991, built to its real size. It's round, with blue seats all the way around and red ones climbing to the wall on both sides, a shallow ceiling of lamps around a big white drum, and scoreboards on the walls behind the baskets instead of one over the floor.",
	},
	{
		n: 2541,
		date: "2026-12-31",
		text: "In 3D, two players who bump into each other just as the play stops straighten up at their own pace; both used to snap upright in an instant. Results don't change.",
	},
	{
		n: 2540,
		date: "2026-12-31",
		text: "The Heat's first home is in 3D: the Miami Arena, where they played from 1988 to 1999. It's a small oval hall with dark green seats, a low wall all the way round the floor and the upper deck right over the last rows, built off film of the 1990 All-Star Game, the 1997 playoffs and a fan's video of 1999. The four-sided scoreboard over the court shows the signs seen on film in 1997 and 1999.",
	},
	{
		n: 2539,
		date: "2026-12-31",
		text: "In online leagues, a phone that comes back online no longer spoils a sim that is under way. A change made without a connection, like releasing a player, could go up in the middle of a league mate's week or month, and the whole sim was taken back. Now it waits until the sim is done.",
	},
	{
		n: 2538,
		date: "2026-12-31",
		text: "Key Plays in 3D run smoother on phones. Between two plays, and while the next one was being made ready, the picture could stop for up to a second or so; now it keeps going. The plays look the same, and results don't change.",
	},
	{
		n: 2537,
		date: "2026-12-31",
		text: "In 3D, shooters push up off the floor into their jump shots. On most of them the player used to pop up a few inches in an instant as his feet left the floor. Results don't change.",
	},
	{
		n: 2536,
		date: "2026-12-31",
		text: "In online leagues, a week or month simmed on a slow connection no longer loses part of its results. When an upload took too long to be confirmed, your device could take its own results for somebody else's and never send the rest: the games were there, but records, stats and finances didn't match them.",
	},
	{
		n: 2535,
		date: "2026-12-31",
		text: "In 3D, a player's hands go to the ball as it comes to them, on a catch or up off his dribble, instead of jumping to it at the last instant. And a hand on an opponent no longer jerks as the player starts to move. Results don't change.",
	},
	{
		n: 2534,
		date: "2026-12-31",
		text: "The Spurs' old home is in 3D: HemisFair Arena, where they played from 1973 to 1993. Up to 1978 it is the small round hall with the low roof, and after that the one with the roof jacked up and a whole upper level built in under it. The scoreboards change with the years too, up to the big one with the video screens, and the row of lit signs along both ends.",
	},
	{
		n: 2533,
		date: "2026-12-31",
		text: "In online leagues, something typed and not saved, like a budget, no longer holds the league up on your device. When the league moved on to the next phase, the game asked if you want to leave the page, and until you answered, your device got no updates and everything else you did waited. Now the page just stays, and the league goes on.",
	},
	{
		n: 2532,
		date: "2026-12-31",
		text: "In 3D, players brushing past the man with the ball lean off him instead of putting their heads and shoulders through his. And a pass straight off the dribble now leaves from his hands; the ball used to jump up off the floor to them. Results don't change.",
	},
	{
		n: 2531,
		date: "2026-12-31",
		text: "The Hornets' first home is in 3D: the Charlotte Coliseum on Tyvola Road, where they played from 1988 to 2002, with its 23,000 teal seats all the way round, the white cloth roof over the steel, the eight-sided scoreboard and the signs of the time. The Bobcats' first season, 2004-05, is played there too.",
	},
	{
		n: 2530,
		date: "2026-12-31",
		text: "3D games on phones run smoother right after the tip-off. The picture could stop for a second or two there, because every layup and dunk a player makes in that whole part of the game was worked out in one go the first time he moved; now each one is worked out when it is coming up. Everyone moves the same as before, and results don't change.",
	},
	{
		n: 2529,
		date: "2026-12-31",
		text: "3D games on iPhones are up about a second sooner again. A mix-up between two of tonight's updates had the picture thrown away and started over while your game was being built. A single highlight's picture gets ready while its play is built now too.",
	},
	{
		n: 2528,
		date: "2026-12-31",
		text: "In online leagues, closing or reloading the game in the middle of simming a week, a month or a playoff round no longer leaves the league unable to sim. It said the league had already played past that day, to everybody, for good.",
	},
	{
		n: 2527,
		date: "2026-12-31",
		text: "In online leagues, the note that a change goes up as soon as the sim finishes is a plain one now and goes away by itself. It was red and stayed until you closed it, as if something had gone wrong.",
	},
	{
		n: 2526,
		date: "2026-12-31",
		text: "3D games on phones are up almost a second sooner again when you skip the opening. The picture now gets ready while the players' steps are still being worked out, instead of after.",
	},
	{
		n: 2525,
		date: "2026-12-31",
		text: "In 3D, a missed shot bounces off the rim the way it should. On about one in four shots off the rim, the ball used to skip to the other side of the hoop for a split second as it touched the iron. Results don't change.",
	},
	{
		n: 2524,
		date: "2026-12-31",
		text: "3D games are lighter still while you watch, phones above all. Each frame leaves about half as much throwaway memory behind, so the phone stops less to clear it, and finding what has moved since the last frame takes half the time. They look the same, and results don't change.",
	},
	{
		n: 2523,
		date: "2026-12-31",
		text: "3D highlights start clean now. Right after the cut into a clip, some players used to slide across the floor, even off the court, before the play got going; now everyone is where he should be from the first moment. This goes for single highlights, player reels and recaps.",
	},
	{
		n: 2522,
		date: "2026-12-31",
		text: "3D games come up sooner still on phones. The picture now gets ready while the opening's doors are still shutting, so the arena is up right as they are due to open. Skip the opening, and the game is up over a second sooner than before.",
	},
	{
		n: 2521,
		date: "2026-12-31",
		text: "Butler's arena is in 3D: Hinkle Fieldhouse in Indianapolis as it is this season, with the ten steel arches and the pale ceiling between them, the tall windows at each end, the balconies over the baskets with their long lit boards, and the big scoreboard with the name on top, all at their real sizes. Other schools with arenas its size can play in one like it too.",
	},
	{
		n: 2520,
		date: "2026-12-31",
		text: "After a play-in, the first games of the playoffs' first round always count in their series. In leagues with numbered days (no real calendar), closing the league right after the play-in could leave them out. A trade also always shows in a player's transactions, and new draft prospects' values are always saved.",
	},
	{
		n: 2519,
		date: "2026-12-31",
		text: "In online leagues, when whoever is simming closes the game for good in the middle of a sim, everybody else can go on after about a minute. It used to take up to ten.",
	},
	{
		n: 2518,
		date: "2026-12-31",
		text: "In 3D, the Bullets' home games from 1973 to 1997 are now played in the Capital Centre in Landover, built to its real size: the blue seats below and red ones above, the dipping roof, the Sky Suites, the row of signs behind the basket, and the Telscreen, the first arena scoreboard with a video screen.",
	},
	{
		n: 2517,
		date: "2026-12-31",
		text: "Two more 3D glitches are gone. When a player had the ball poked away right after a rebound, it could shoot 15 feet across the floor in an instant; now it's knocked loose right where he has it. And players' toes no longer dip through the floor when they turn. Results don't change.",
	},
	{
		n: 2516,
		date: "2026-12-31",
		text: "3D games at McNichols Sports Arena, the Nuggets' home from 1975 to 1999, are now played in the real building: its orange and gold seats (burgundy in its last seasons), the dark upper deck all the way round, the pipe roof with its hanging lamps, and the scoreboards on the upper deck at both ends, with colored lamps in the early years and a video screen from 1986 on.",
	},
	{
		n: 2515,
		date: "2026-12-31",
		text: "3D games come up sooner on phones. The players, the arena and everything around the court are now made ready while the game itself is still being built, so there is much less waiting behind the closed doors before the picture opens.",
	},
	{
		n: 2514,
		date: "2026-12-31",
		text: "In 3D, players' arms are livelier. Their hands swing with their steps when they run sideways or backwards too, not only straight ahead, and their arms stay straighter when setting a screen, getting by one or boxing out. An arm now swings around the body instead of through it, and steady runners push off a little straighter. Only how it looks changed, not results.",
	},
	{
		n: 2513,
		date: "2026-12-31",
		text: "In online leagues, when two devices play the All-Star Game at the same moment, the first one counts for everybody, like any other game.",
	},
	{
		n: 2512,
		date: "2026-12-31",
		text: 'In online leagues, league mates are no longer told "the league is simming" for up to ten minutes when the device in charge of simming was closed or reloaded in the middle of a sim and is back.',
	},
	{
		n: 2511,
		date: "2026-12-31",
		text: "In online leagues, a change you made just before closing the game no longer undoes what you do right after opening it again. While a sim held the first one back, your newest changes to the same team (a bet, a retired number) could disappear from your own device, and your next change then went out without them.",
	},
	{
		n: 2510,
		date: "2026-12-31",
		text: "3D games are lighter to run, phones above all. Players take about a twentieth less work every frame, and leave about an eighth less throwaway memory for the phone to stop and clear. They look the same, and results don't change.",
	},
	{
		n: 2509,
		date: "2026-12-31",
		text: "In online leagues, players you marked as untouchable stay marked when the league changes something about them. And in a league with its own server, a photo changed or a face reset in the Face Converter now reaches everybody (it's the commissioner's to do).",
	},
	{
		n: 2508,
		date: "2026-12-31",
		text: "In online leagues, everybody now always has the same All-Stars. When the All-Star Game was moved up, or a league mate's own game was the last one before the break, the All-Star teams, awards and news were only on the device in charge of simming.",
	},
	{
		n: 2507,
		date: "2026-12-31",
		text: "3D players move more cleanly. The last few days' updates had brought in some glitches: bodies hopping slightly with each step, legs crossing through each other, players gliding a step or two without putting a foot down, and turning all the way around in an instant. Those are fixed in every 3D game, pro and college. Only how it looks changed, not results.",
	},
	{
		n: 2506,
		date: "2026-12-31",
		text: "In online leagues, renaming an award, filling in old award voting and clearing the filed recaps now reach everybody's device. They used to change only the device where the button was pressed.",
	},
	{
		n: 2505,
		date: "2026-12-31",
		text: "The Trading Block now comes back exactly as you left it. Going to a player's page and back used to check players you had unchecked or picked on an earlier visit. Your players, picks, what you're looking for and the offers are all saved as you change them, and every other page you go back to now updates itself fully if something changed while you were away.",
	},
	{
		n: 2504,
		date: "2026-12-31",
		text: "In 3D, players now push off hard when they take off: the back foot stays down until the leg is nearly straight, like a real player's first steps. Players running upright also stand a little taller, and feet slide less when players stand still. Only how it looks changed, not results.",
	},
	{
		n: 2503,
		date: "2026-12-31",
		text: "Players look more like real people in 3D games. Light skin is no longer chalky white or gray, and combed hair now thins out at the hairline strand by strand, with no hard edge or bare gaps between the locks.",
	},
	{
		n: 2502,
		date: "2026-12-31",
		text: "What teams say about their trades (on each trade's page) has been rebuilt. Every team now has its own way of talking, and says what really drove that deal: who it got and what he did last season, why he fits, the contract, the price, how many teams were interested, the players it's thanking, and its other moves that year. Teams no longer repeat each other's lines.",
	},
	{
		n: 2501,
		date: "2026-12-31",
		text: "A game's page in the Sportsbook and the Nightly Recap story now show games team against team, the same way the Daily Schedule does: each team's logo, colors, name and record or score, with its top player and his stats in a small row underneath instead of a big face.",
	},
	{
		n: 2500,
		date: "2026-12-31",
		text: "Daily Schedule games are redesigned to be team against team: each team's logo, colors and name lead the card with its record or score, and the time, network, spread and over/under are in the middle. Each team's top player is now in a small row underneath instead of a big face.",
	},
	{
		n: 2499,
		date: "2026-12-31",
		text: "Season So Far (Season in Review once the season is over) is redesigned to look like the rest of the game, with the same sortable tables as every other page. Breakout and declining players show each stat's change from last season, and every story of the year is in one table you can search.",
	},
	{
		n: 2498,
		date: "2026-12-31",
		text: "In 3D, sprinting players' feet now swing through like real sprinters': the toes hang further down behind them. Players speeding up push off with a straighter leg, and joggers' feet slide along the floor about half as much. Only how it looks changed, not results.",
	},
	{
		n: 2497,
		date: "2026-12-31",
		text: "In 3D, a running player's feet now move like a real runner's: the toes point down behind him as his heel comes up, he pushes off over them, and he lands on his heel. Before, his feet stayed nearly flat in the air. Players also get a bit lower when they speed up. Only how it looks changed, not results.",
	},
	{
		n: 2496,
		date: "2026-12-31",
		text: "In 3D, players running straight stand up taller on straighter legs, and get low when they speed up, stop or cut, like real players. Before, they ran with the same bent knees whatever they did. Slow jogs push off with a straighter leg too. Only how it looks changed, not results.",
	},
	{
		n: 2495,
		date: "2026-12-31",
		text: "In 3D, runners use their legs like real players. The back leg gets nearly straight as they push off, they rise and dip with every step, the foot comes up behind them and swings through instead of dragging along the floor, and the shin reaches forward before they land.",
	},
	{
		n: 2494,
		date: "2026-12-31",
		text: "In 3D, players who stand still no longer drift forward and back for no reason: they lean because they speed up or stop, like real players. Runners' arms now swing in across the body and their hands come up at the end of each swing, and their shoulders turn a little more. A defender gets down as he picks up the man with the ball. Only how it looks changed, not results.",
	},
	{
		n: 2493,
		date: "2026-12-31",
		text: "In 3D, players run with their whole upper body. Their shoulders turn against their legs with every step and they sway a little from side to side, more the faster they go, where their chests used to stay almost still over moving legs. Players also rock back and forth less while they stand. Only how it looks changed, not results.",
	},
	{
		n: 2492,
		date: "2026-12-31",
		text: "In 3D, players near each other away from the ball look like they feel each other. With a man close by they get lower and bring their hands up, as real players do, and everybody now leans to one side or the other as they stand, shift and turn, where they used to stay stiffly upright. Only how it looks changed, not results.",
	},
	{
		n: 2491,
		date: "2026-12-31",
		text: "In 3D, the man guarding the ball gets into a real defender's stance. He sits down with his feet spread, one of them ahead, and leans forward over them, where he used to guard nearly straight up, and whoever picks up the ball after a switch or in help does the same. Only how it looks changed, not results.",
	},
	{
		n: 2490,
		date: "2026-12-31",
		text: "In 3D, players run with real strides. The front foot reaches out and lands flat, the back foot pushes off its toes and swings through with the heel up, and a man who runs low takes longer steps, where he used to fold his knees over feet that stayed under him. Only how it looks changed, not results.",
	},
	{
		n: 2489,
		date: "2026-12-31",
		text: "In 3D, players without the ball get low like real ones. They sit down in their knees when they guard, cut and change speed, one man lower than the next, where everyone used to run around nearly upright at the same height. Only how it looks changed, not results.",
	},
	{
		n: 2488,
		date: "2026-12-30",
		text: "In 3D, players without the ball use their arms like real ones. They point, call for it with a hand up, put a hand in the passing lane, rest their hands on their hips or let them hang, and no two do the same thing, where everyone used to hold their arms bent by their sides. Only how it looks changed, not results.",
	},
	{
		n: 2487,
		date: "2026-12-30",
		text: "In 3D, defenders fight past screens more like real ones. They sink low and drive off their legs with the knees bent, where they used to slip by standing nearly upright. Men setting a screen, boxing out or being boxed out stand a little lower too. Only how it looks changed, not results.",
	},
	{
		n: 2486,
		date: "2026-12-30",
		text: "In 3D, players use their bodies more like real ones on screens and box-outs. They get lower, lean further into each other, and hold a man off or fight past him with their arms out straighter, where everyone used to stand up against each other in nearly the same pose. The shooting arm on layups is a little straighter too. Only how it looks changed, not results.",
	},
	{
		n: 2485,
		date: "2026-12-30",
		text: "Everything answers your finger faster on phones. Links and buttons light up the moment you touch them and open as you let go, so one tap is enough. Checkboxes on the Trade page fill in right away, player pages open faster, and going back shows the page you left at once instead of flashing the one you were on.",
	},
	{
		n: 2484,
		date: "2026-12-30",
		text: "The Players traded away popup on the trade screens has a season dropdown. Pick next season or the one after to see how many points, and how much of a mood penalty, your team will still have then, with the trade you're working on counted in.",
	},
	{
		n: 2483,
		date: "2026-12-30",
		text: "In 3D, players learned the behind-the-back dribble from real ones. The hand takes the ball back past the hip and sweeps it around with a wide base, and the other hand is there to meet it, where the arm used to whip around quickly on its own. Only how it looks changed, not results.",
	},
	{
		n: 2482,
		date: "2026-12-30",
		text: "The ratings popup by a just drafted player's name shows his ratings and age as of the draft. For anyone who spent more than a year in college it showed his first college season's.",
	},
	{
		n: 2481,
		date: "2026-12-30",
		text: "In 3D, players step like real NBA players: a small step is quick and a long one takes longer, where small steps used to glide slowly. Feet now stay planted between steps more, which shows most around screens, box-outs and when standing with the ball. Only how it looks changed, not results.",
	},
	{
		n: 2480,
		date: "2026-12-30",
		text: "In 3D, players learned lobs and tip-ins from real ones. Going up for a lob, a player gets low, jumps with both arms up, catches it on the way and finishes, and a missed shot is tipped back in with one hand. The shooting arm is also straighter as a layup goes up, and players jump only as high as the ball needs. Only how it looks changed, not results.",
	},
	{
		n: 2479,
		date: "2026-12-30",
		text: "In 3D, players learned contact away from the ball from real ones: setting a screen, getting past one, boxing out and being boxed out. Each does it like one real player who fits that moment, low and leaning into it, instead of throwing his arms up. Only how it looks changed, not results.",
	},
	{
		n: 2478,
		date: "2026-12-30",
		text: "Smart CPU teams now find far more of the trades that make both teams better, especially in the summer. A team goes after what helps it most, offers what the other team really wants, and sees at once when a rival's trade changes the title race. Before a player is traded, his team asks everybody else who could pay more for him. A team trading a young player for draft picks now counts how much better he can still get, and each team makes the best deal it has open first. Swaps that hardly help either team are gone. Trade days during the season also take about half as long to sim.",
	},
	{
		n: 2477,
		date: "2026-12-30",
		text: "In 3D, players learned layups, floaters and dunks from real ones. On the move they go up off one foot with the other knee up, the ball in the hand that finishes, and their feet no longer slide under them.",
	},
	{
		n: 2476,
		date: "2026-12-29",
		text: "Draft pick notifications show a player's ratings as of the draft again. For anyone who spent more than a year in college they gave his first college season's. Draft History's At Draft column had the same mistake, and players already drafted are corrected too.",
	},
	{
		n: 2475,
		date: "2026-12-29",
		text: "A draft prospect's scouting report is now made of the same tables as the rest of his page: tap a column to sort, use the menu to pick columns or export. Strengths and weaknesses are one table, his latest season is on top, and the pros he plays like show their faces, skills and stats.",
	},
	{
		n: 2474,
		date: "2026-12-29",
		text: "3D shooters now take a bump like real ones and still get the shot off, on jumpers, floaters and layups, foul or not. Taught by NBA shooters getting hit on film: the chest gives, one leg swings out toward the man who hit him while the other folds up under him, the free arm goes out for balance and he lands with his feet wide, all while the shooting arm stays up and squared to the rim. Before, they stayed stiff as a board. Makes and misses are the same as ever.",
	},
	{
		n: 2473,
		date: "2026-12-29",
		text: "With Smart CPU on, teams no longer turn down a better pick in the same draft for a worse one, like the 5th pick for the 6th. They now see a pick as a choice of whoever is left, not as one set player. A higher pick's bigger salary still counts against their cap space, so a team can still say no when it would only pay the same player more.",
	},
	{
		n: 2472,
		date: "2026-12-29",
		text: "3D players learned to dribble, taught by real men's dribbling and NBA film. The hand now goes down with the ball, lets it go about halfway to the floor and comes back up with it, elbow in and the body leaning into the run, instead of chasing the ball with a stiff arm held out wide. The ball is really under the hand that has it, going into and out of a dribble too.",
	},
	{
		n: 2471,
		date: "2026-12-29",
		text: "Tiered lottery: the odds on the Draft Lottery page are now always exact, and the page opens much faster. The four projected conference finalists now come from the bracket, two from each conference, instead of the four best records, and in the playoffs a team that's knocked out goes back into the lottery. Trying another draft type and going back to COLA keeps every team's COLA points. Traded picks outside the lottery show the record of the team they came from.",
	},
	{
		n: 2470,
		date: "2026-12-29",
		text: "The shot chart has a new look. Each team now has its own half court, seen from up behind it, with the basket and the lane in the team's color and its logo on the floor. Made shots are green dots and misses are red crosses, and pointing at a shot (or tapping it) also draws its path to the rim. The score that stays at the top of a game's page as you scroll is easy to read again in the light theme.",
	},
	{
		n: 2469,
		date: "2026-12-29",
		text: "Pausing a 3D game or clip now holds everything still: the fans and benches stop too, and the player with the ball no longer flickers back and forth. In scouting report film and other 3D clips, the score bug keeps the play's own clock and team fouls when a clip ends instead of flashing FINAL, and the ball no longer flies in from somewhere else as a clip starts.",
	},
	{
		n: 2468,
		date: "2026-12-29",
		text: "3D players learned to pass and catch, taught by NBA film and a passing clinic. They draw the ball in, step into the pass and put their arms all the way through it, and their hands stay out there after it, palms turned over. On a catch their hands go out to meet the ball and bring it in, and they no longer jerk at it as it arrives or leaves.",
	},
	{
		n: 2467,
		date: "2026-12-29",
		text: "3D players learned to jump. Going up to contest a shot, block one or grab a rebound, they now bend their knees first, reach with straight arms, come down as gravity has it and give at the knees as they land, learned from real men's jumps and NBA film. A shot blocker's hand is on the ball now instead of a foot away from it, and a rebounder goes up in time for the ball to land in his hands.",
	},
	{
		n: 2466,
		date: "2026-12-29",
		text: "3D shooters now really snap their wrist. On every jump shot and free throw, left-handers too, the hand flicks over as the ball leaves and hangs there, palm down, and the shooting arm stays up to watch the ball to the rim instead of dropping as he lands. Before, the hand turned sideways and came down too soon to notice.",
	},
	{
		n: 2465,
		date: "2026-12-29",
		text: 'The Auto Play Scheduler has a new setting, "Stop when the regular season ends". With it on, auto play turns itself off before the playoffs instead of going on into them.',
	},
	{
		n: 2464,
		date: "2026-12-29",
		text: "A college player's page now says which draft his odds are for, such as \"2029 draft odds\". Once a draft starts, the odds are for the next year's.",
	},
	{
		n: 2463,
		date: "2026-12-29",
		text: "Shared leagues now keep their updates in the cloud for 30 days instead of 6, so you can be away for up to a month and pick up where you left off. A change you made offline before going away still goes up when you're back.",
	},
	{
		n: 2462,
		date: "2026-12-29",
		text: "A college player's scouting report no longer disappears once he's in the draft. It stays on his page and in Draft Scouting until he's picked, held up against the rest of his draft class.",
	},
	{
		n: 2461,
		date: "2026-12-29",
		text: "3D players learned to run with their weight. Off the ball they now lean into a sprint, push off a planted foot on the first step, sit back to stop, and slide and turn with their feet under them, learned from real men's movement and NBA film. Their feet stay where they plant them, and a man needs a moment to get up to speed or to stop, about as often as NBA players change pace hard.",
	},
	{
		n: 2460,
		date: "2026-12-29",
		text: "Orlando's court from 2021-22 on no longer has brown lines drawn round every square: its parquet is real-looking wood now, like the Magic's own floor. The parquet floors the game draws itself lose the dark lines between their squares too.",
	},
	{
		n: 2459,
		date: "2026-12-29",
		text: "With Smart CPU on, simming the draft takes about half as long.",
	},
	{
		n: 2458,
		date: "2026-12-29",
		text: "The page of a trade now has each computer team telling the media why it made the deal. It's the real reason, saved the moment the trade is made, so trades from before this update don't have one.",
	},
	{
		n: 2457,
		date: "2026-12-29",
		text: "Computer teams trade more, each for its own good. A team with no real shot at the title now sells its best players while they're still worth a lot, for a pile of first-round picks or young talent, and contenders bid against each other for them. They no longer hold out for prices nobody would pay, or give up a star for role players.",
	},
	{
		n: 2456,
		date: "2026-12-29",
		text: "3D players keep their body weight when they have the ball. Pulling up off the dribble, catching on the move and passing on the run, they now lean back against their stop and into where they push off, like they already did without the ball, instead of standing up straight the moment the ball was in their hands. Left-handed shooters no longer flip to the other side for a split second as they go into a shot.",
	},
	{
		n: 2455,
		date: "2026-12-29",
		text: "The 3D scenes on other pages, like the one at the top of your roster, give the pictures they use back to your phone when you leave. Each kind of scene used to keep its own until the page was closed, which left less memory for 3D games.",
	},
	{
		n: 2454,
		date: "2026-12-29",
		text: "In the playoffs, the buttons for today's and yesterday's games open the right day again. If your device still had a game from an earlier night down as live, today's games opened opening night, yesterday's opened today, and the date at the top was stuck on that earlier night.",
	},
	{
		n: 2453,
		date: "2026-12-29",
		text: "With 3D Quality on Medium, 3D scenes no longer start by themselves on other pages, like the one at the top of your roster. They used up memory a phone needs for the next 3D game. And a phone that had 3D games crash twice no longer gets switched for a day to a way of drawing them that takes even more memory.",
	},
	{
		n: 2452,
		date: "2026-12-29",
		text: "3D games on Low have the arena and the fans now. They're drawn once as the game opens and kept as a soft picture around the court, so they cost your phone very little. Ultra Low is still just the court and the players.",
	},
	{
		n: 2451,
		date: "2026-12-29",
		text: "3D jump shots carry their weight like real ones. A player drifting left, right, back or toward the hoop as he shoots leaves his legs behind him as he pushes off, then reaches his front foot out to land on, instead of coming straight down on the same two feet every time. On a fadeaway, how he leans now follows how fast he is really going back. Taught by a virtual player who learned to shoot with real weight and human joints.",
	},
	{
		n: 2450,
		date: "2026-12-29",
		text: "Global Settings has a new 3D Quality setting, for the device you're on: High, Medium, Low, Ultra Low or Off. Low and Ultra Low show just the court and the players, and Off plays games on the 2D court. If your phone gets hot or 3D games crash on it, try Ultra Low. On Auto, older phones start on a lower one by themselves.",
	},
	{
		n: 2449,
		date: "2026-12-29",
		text: "A phone that runs short of memory while a 3D game loads now builds that game in smaller steps, with about half the memory the building took before, so the page is much less likely to crash. Loading takes a little longer on those phones, and nothing changes on the others.",
	},
	{
		n: 2448,
		date: "2026-12-28",
		text: "In a shared league, a game somebody starts to sim and then leaves (phone closed, app put away) is free for everybody about a minute later, not up to 10 minutes. Auto play no longer stops for good when the computer running it loses its connection for a moment. And the first sim after opening the league no longer waits on old games nobody ever played.",
	},
	{
		n: 2447,
		date: "2026-12-28",
		text: "In 3D games you can now tell a player who creates his own shot from a spot-up shooter by watching. Good ball handlers keep the ball, work and get by their man more often, while slower shooters mostly catch it and let it go.",
	},
	{
		n: 2446,
		date: "2026-12-28",
		text: "Exhibition games can now be pro against college, or college against college. On the Exhibition Game page, pick College next to a league that has it, then any season and school. You can also play by college rules, under Game Sim Settings.",
	},
	{
		n: 2445,
		date: "2026-12-28",
		text: "3D games on phones no longer turn choppy for a day after the page once had to reload itself in the middle of one. Phones stuck that way go back to normal with this update, and each game gives its memory back when you leave it, which leaves more room for the next one.",
	},
	{
		n: 2444,
		date: "2026-12-28",
		text: "In a shared league, a change you make while your device is running the league's next step (a draft pick or the next phase) can no longer get lost without you knowing. If it didn't go through, you're told, so you can do it again.",
	},
	{
		n: 2443,
		date: "2026-12-28",
		text: "In 3D games how hard a shot looks now goes with whether it goes in, as in the NBA. Shots that miss more often have a defender right there with a hand up, and makes come more often from a man who got free, at the rim above all.",
	},
	{
		n: 2442,
		date: "2026-12-28",
		text: "Smart CPU teams sign useful free agents on minimum deals that they used to leave unsigned, down to their last roster spot. They also no longer overrate themselves for holding two very similar draft picks.",
	},
	{
		n: 2441,
		date: "2026-12-28",
		text: "NBA shorts from before 1970 match the real ones in 3D games too, wherever photos of them could be found: the Lakers' name down the side, the Knicks' NY, the Royals' crown, the Celtics' shamrock and more. That was the last batch, so every season has now been gone over.",
	},
	{
		n: 2440,
		date: "2026-12-28",
		text: "NBA shorts from the 1970s match the real ones in 3D games too, wherever photos of them could be found. Logos and letters on short shorts are no longer squashed for any team in any season. The seasons before 1970 follow.",
	},
	{
		n: 2439,
		date: "2026-12-28",
		text: 'Watching four live 3D games at a time on a computer takes much less out of the browser. On some computers, Macs above all, the page could crash after a few minutes ("Aw, Snap!").',
	},
	{
		n: 2438,
		date: "2026-12-28",
		text: "In 3D games players going up for a rebound jump as high as their jumping rating says, as they already did on shots and blocks. They all used to jump the same.",
	},
	{
		n: 2437,
		date: "2026-12-28",
		text: "NBA shorts from the 1980s match the real ones in 3D games too, for every team: front, back and both sides. Letters and logos on them are no longer squashed on the short shorts of the time. Pairs a team already wore in the 1970s are fixed back to when it first wore them. The older seasons follow.",
	},
	{
		n: 2436,
		date: "2026-12-28",
		text: "NBA shorts from the 1990s match the real ones in 3D games too, for every team: front, back and both sides. Pairs a team already wore in the 1970s and 1980s are fixed back to when it first wore them. The older seasons follow.",
	},
	{
		n: 2435,
		date: "2026-12-28",
		text: "In 3D games big men with the ball take longer to stop, turn and change direction than guards do, by their height and speed ratings. Quick guards cut as sharply as before.",
	},
	{
		n: 2434,
		date: "2026-12-28",
		text: "NBA shorts from 1999-2000 to 2009-10 match the real ones in 3D games too, for every team: front, back and both sides. Pairs a team already wore in the 1990s are fixed back to when it first wore them. The older seasons follow.",
	},
	{
		n: 2433,
		date: "2026-12-28",
		text: "Practice jerseys in the 3D picture on the Roster page always have the team's own name on them. At practice on the road they had the name of the city the team was visiting.",
	},
	{
		n: 2432,
		date: "2026-12-28",
		text: "NBA shorts from 2010-11 to 2016-17 match the real ones in 3D games too, for every team: front, back and both sides. Pairs a team already wore earlier are fixed back to when it first wore them.",
	},
	{
		n: 2431,
		date: "2026-12-28",
		text: "In 3D games you can now tell a slow big man from a quick guard by how he moves with the ball, all game long. Guards and wings get to the rim at full speed, big men keep to their own pace, and everybody in between goes by his height and speed ratings.",
	},
	{
		n: 2430,
		date: "2026-12-28",
		text: "Blocks and assists go to the right shots, like in the NBA. Most blocks now come at the rim, and few on threes (they were a third of all blocks). Big men get more of their baskets off a teammate's pass, and guards make more of their own. Team scoring, shooting, blocks and assists stay where they were; a few passers average up to about one assist more or less. College too.",
	},
	{
		n: 2429,
		date: "2026-12-28",
		text: "NBA shorts from past seasons match the real ones in 3D games too: every team from 2017-18 on, front, back and both sides, plus the older Warriors, Lakers, Grizzlies, Rockets, Raptors, Jazz and Hornets pairs. The rest of the older seasons follow.",
	},
	{
		n: 2428,
		date: "2026-12-28",
		text: "Discord waits for live games too. While somebody is still watching a game, whatever gives it away is posted once it's over. The day's other scores go out right away.",
	},
	{
		n: 2427,
		date: "2026-12-28",
		text: "NBA shorts in 3D games match the real ones. The Celtics have one stripe on each side instead of two, and all 30 teams were redone from photos of the front, back and sides, along with every earlier season that wore the same shorts.",
	},
	{
		n: 2426,
		date: "2026-12-28",
		text: "A 3D game is the same on a phone as on a computer again. Now and then a player stood a little off from where he was on the other one.",
	},
	{
		n: 2425,
		date: "2026-12-28",
		text: "Notifications don't spoil the game you're watching live anymore. How your week went, the day's scores and other news of that game wait until it's over, on your phone too when you're watching on a computer.",
	},
	{
		n: 2424,
		date: "2026-12-28",
		text: "Blocks in 3D games look like real blocks: the man who gets it comes in the way NBA shot blockers do, goes up in front of the shooter or beside him with one hand on the ball as it leaves his hand, and jumps only as high as it takes. Before, he often flew by and blocked it from behind the shooter's back.",
	},
	{
		n: 2423,
		date: "2026-12-28",
		text: "Customize Player has no Auto for gear anymore. It shows what the player really has on, and you change any of it or press Random. Once you change something, his whole look is saved and stays that way. Only a new injury can add something, like a knee sleeve, unless you set that piece to None.",
	},
	{
		n: 2422,
		date: "2026-12-28",
		text: "3D players with the ball move more like what their ratings say. A slow big man takes a drive at his own pace instead of flying down the lane, and quick guards get to top speed more often. Now and then somebody still surprises you.",
	},
	{
		n: 2421,
		date: "2026-12-28",
		text: "3D shooters go straight up and land over their feet now. Since this afternoon everybody leaned back as he shot and came down with his feet out in front of him.",
	},
	{
		n: 2420,
		date: "2026-12-28",
		text: "Made-up players are left-handed in 3D games as often as real NBA players are: about 9 in 100, instead of 10.",
	},
	{
		n: 2419,
		date: "2026-12-28",
		text: "3D games: big men score inside the way big men do. They post up and back their man down, catch it near the lane and go in, or run to the rim for it, and far less often dribble it all the way up the floor to dunk. How often each comes depends on a player's ratings.",
	},
	{
		n: 2418,
		date: "2026-12-28",
		text: "Real players shoot with their real hand in 3D games: lefties like James Harden, Jalen Brunson and De'Aaron Fox are lefties. New real players leagues have it from the start. For a league you already have, press Apply Real Shooting Hands at the top of League Settings.",
	},
	{
		n: 2417,
		date: "2026-12-28",
		text: "3D players running with the ball, bringing it up the court above all, run with even steps now. Before, they took a long step and then a short one, over and over, like a limp, and their bodies bobbed up and down with it.",
	},
	{
		n: 2416,
		date: "2026-12-28",
		text: "Plays opened in 3D from the play-by-play, the shot chart or a highlight now start before the shot instead of after it, and wait until you can see them. In Game Flow you can step to any play, watch it right there, or press Start here to open the 3D replay from that spot.",
	},
	{
		n: 2415,
		date: "2026-12-28",
		text: 'Shared leagues: a device getting a result it missed is done with it much sooner, on a bad connection too, and never stays stuck on "still getting a result it missed". A sim tapped meanwhile waits for it and goes ahead.',
	},
	{
		n: 2414,
		date: "2026-12-28",
		text: "3D ball handlers move like athletes too: on crossovers, drives, gathers and layups, and bringing the ball up or getting back on defense, players stand up out of their hunch, on straighter legs, with their arms swinging in time with their steps.",
	},
	{
		n: 2413,
		date: "2026-12-28",
		text: "3D games: players without the ball no longer hang back by half court while their team runs its play. They come in and take part, as often as NBA players do.",
	},
	{
		n: 2412,
		date: "2026-12-28",
		text: "The Real Calendar schedules games the way the NBA does now: fewer back-to-backs, no more four games in five nights, longer road trips, two games in a row at the same arena now and then, more games on Thursdays, mostly conference games in October and November, and all 30 teams on the last day, East first and West late. Matchups GMs picked for Rivals Week get their night. New schedules only: a season already under way keeps its games.",
	},
	{
		n: 2411,
		date: "2026-12-28",
		text: "3D players carry themselves like athletes: they stand and run upright instead of hunched, their arms swing in time with their legs, passes come off the chest with a follow-through, and jump shots go up straighter.",
	},
	{
		n: 2410,
		date: "2026-12-28",
		text: "Shared leagues: a device that never got a game's result, college games included, notices it and gets it from the league by itself within a minute or so. Until it has it, that device doesn't sim, so no game is played twice. An app closed right after a game no longer loses that game's result.",
	},
	{
		n: 2409,
		date: "2026-12-28",
		text: "With games on the real clock, the All-Star Game is shown like every other game: a card with its tip time, both sides in their own colors, a live score at the top of every page, and a final with its story. Who won and who's MVP stay hidden till it's over.",
	},
	{
		n: 2408,
		date: "2026-12-28",
		text: 'Live games: a game no longer stays on "Loading..." when its plays are slow to arrive or a step goes missing on the way. It is asked for again within seconds, and Auto switch shows another game meanwhile.',
	},
	{
		n: 2407,
		date: "2026-12-28",
		text: "3D: the assistant coaches in the row behind each bench wear their own team's colors again. In every arena where the home team sits on the left (Boston, Los Angeles and most others), the two teams' were swapped.",
	},
	{
		n: 2406,
		date: "2026-12-28",
		text: "College: a device could show All-Star Sunday as today while the league was still on the Friday before it, with that night's college games to play. Every device is on the same day now. Auto Play Scheduler has a new switch, Sim college-only days right away: days without NBA games, like the All-Star break, no longer take a turn of their own.",
	},
	{
		n: 2405,
		date: "2026-12-28",
		text: "Game previews on the Daily Schedule read as one story now, pro and college: everything under the headline has to do with it, streaks are told plainly, and a fact that doesn't fit is left out.",
	},
	{
		n: 2404,
		date: "2026-12-28",
		text: "3D on phones: a game that gets fully ready before it starts now waits one more second for the phone to have its memory back. The page could close a few seconds into the game.",
	},
	{
		n: 2403,
		date: "2026-12-28",
		text: "Discord notifications read cleanly on a phone: no more ** around them, a day's scores show the scores themselves with your league's own games first, injuries say whose player it is, and college scores fit without being cut off.",
	},
	{
		n: 2402,
		date: "2026-12-28",
		text: "Leagues with their own server: when two things happened to the same player or team in the same moment (a game was played and the lineup was changed, say), the first of them never reached anybody's screen. Now everything gets there.",
	},
	{
		n: 2401,
		date: "2026-12-28",
		text: "College: Daily Schedule opens again when the next game up is a tournament game on a later night, such as the national title game. It could fail to load.",
	},
	{
		n: 2400,
		date: "2026-12-28",
		text: "Leagues with their own server and college: a school's game can be simmed or watched on its own again (the server took it back and said it couldn't be played), and Auto-recruit can be switched on, not only off. In every league with its own server, a former player's number can be pre-retired wherever he plays now.",
	},
	{
		n: 2399,
		date: "2026-12-28",
		text: "The buttons for yesterday's and today's games open the right days. Once all of a day's games had started, yesterday's opened today's.",
	},
	{
		n: 2398,
		date: "2026-12-28",
		text: "Shared leagues: tapping Sim or Watch on a game the league has just played now tells you it has been played, not that it isn't yours. And where a league has its own server, you can sim and watch the game of the school you follow, also when you don't coach it.",
	},
	{
		n: 2397,
		date: "2026-12-28",
		text: "3D: jump shots and free throws now follow real NBA players' own, filmed and tracked, from the gather to the follow-through: shoulders, elbows, guide hand and all.",
	},
	{
		n: 2396,
		date: "2026-12-28",
		text: 'Shared leagues: when something you do can\'t be done right now, the page no longer acts as if it was. It could say "Signed" or "Saved" next to the message that it wasn\'t, show a bet as placed, or close and lose the note you had typed.',
	},
	{
		n: 2395,
		date: "2026-12-28",
		text: "Joining an online league on a bad connection: the download waits for the connection to come back and goes on from there, instead of failing with a technical message.",
	},
	{
		n: 2394,
		date: "2026-12-28",
		text: "Shared leagues: what you change in the very second your phone gets its connection back reaches everybody. It could stay on your phone only.",
	},
	{
		n: 2393,
		date: "2026-12-28",
		text: "Shared leagues: what you do in the first seconds after opening the league now waits until it is connected, and then gets done. It used to be dropped without a word. And when something can't be done, you are told every time.",
	},
	{
		n: 2392,
		date: "2026-12-28",
		text: "3D games: rebounds look like real ones. Most of the time only one or two players jump for the ball, each at his own moment and usually with one hand, while the others hold their man off with a wide stance.",
	},
	{
		n: 2391,
		date: "2026-12-28",
		text: "Shared leagues: when two of you pick the same school at the same moment, the first one has it and the other picks again. News of what a GM does, like a retired number, is on everybody's device, not only his. And a change made right as a league mate's comes in no longer takes his back out.",
	},
	{
		n: 2390,
		date: "2026-12-28",
		text: "3D games: players catch, hold and pass the ball the way real ones do. They take it in and keep it low by the belt, and their arms come down right after a pass instead of staying stretched out. Defenders contesting a shot no longer leap too high.",
	},
	{
		n: 2389,
		date: "2026-12-28",
		text: "3D on phones: opening one highlight right after another no longer keeps two 3D pictures in memory at once, which could close the page. The next one starts when the last one is gone.",
	},
	{
		n: 2388,
		date: "2026-12-28",
		text: "Shared leagues: when two of you do something at the same moment, both count. Two coaches going after the same recruit, two of you picking a school, or a sportsbook bet placed just as another of yours was paid out could lose one of the two, and a won bet could go unpaid.",
	},
	{
		n: 2387,
		date: "2026-12-28",
		text: "Shared leagues: two games played on two devices at the same moment both get their big games under Statistical Feats. One of the two could be missing.",
	},
	{
		n: 2386,
		date: "2026-12-28",
		text: "Shared leagues: a game you watched or simmed isn't taken back any more because a computer team released or signed a player at that moment who had just gone somewhere else.",
	},
	{
		n: 2385,
		date: "2026-12-28",
		text: "Shared leagues: a phone or computer that was away for so long that the changes it missed aren't kept online any more gets the whole league again by itself, from a league mate's device. It used to be stuck trying.",
	},
	{
		n: 2384,
		date: "2026-12-28",
		text: "Shared leagues: deleting the league from your phone and joining it again no longer sends in an old change of yours that was still waiting to upload. It used to go up over the newer league.",
	},
	{
		n: 2383,
		date: "2026-12-28",
		text: "Shared leagues: a phone or computer whose clock is a little off no longer takes a league mate's live game for over, or misses that somebody is simming. Every device goes by the league's clock.",
	},
	{
		n: 2382,
		date: "2026-12-28",
		text: "Shared leagues: news of who signed off the free agency lists goes to phones once that day has counted for the league. It could go out for a day that was then played on another device instead, with other results.",
	},
	{
		n: 2381,
		date: "2026-12-28",
		text: "Shared leagues with college basketball: a lineup set on your phone always counts for your school's next game. The device in charge of simming could already have that game worked out with the old lineup.",
	},
	{
		n: 2380,
		date: "2026-12-28",
		text: "Shared leagues: a day of free agency always goes by the free agents everybody has on their list at that moment. A device that had only just opened the league, or had lost touch with it for a while, could play the day without somebody's list, or with an old one.",
	},
	{
		n: 2379,
		date: "2026-12-28",
		text: "Shared leagues: Undo after a trade or a signing is over once the league has moved on, on whichever device that was. A trade could be taken back after a league mate's device had already played the games with it.",
	},
	{
		n: 2378,
		date: "2026-12-28",
		text: "Shared leagues with college basketball: when two of you traded for the same player at the same moment, both trades could go through. Now the first one counts and the other is taken back. A trade made while one of the teams was playing can't undo that game in its record any more either.",
	},
	{
		n: 2377,
		date: "2026-12-28",
		text: "3D: the player with the ball now moves by himself, the way everybody else on the floor already does, instead of playing set animations. He drives with longer strides and his back up, drops his arms after a pass, and keeps one foot down when he stands holding the ball.",
	},
	{
		n: 2376,
		date: "2026-12-28",
		text: "3D: passes go to open men the way NBA passes do. Defenders help toward the ball and leave the man it goes to next, shooters are already set up out at the arc when it comes, and teammates and defenders bunch up less.",
	},
	{
		n: 2375,
		date: "2026-12-28",
		text: 'Shared leagues: a Ready you tapped while your connection was down could be lost for good, with the button grayed out until you reloaded and the league waiting for you. The same went for a chat message, a free agent offer or "Sim here". They now go out as soon as the connection is back.',
	},
	{
		n: 2374,
		date: "2026-12-28",
		text: "3D: dunkers' arms, heads and shoulders don't go through the backboard any more.",
	},
	{
		n: 2373,
		date: "2026-12-28",
		text: "Shared leagues: when moving on to the next phase (or a sim) breaks off halfway with an error, the league is put back as it was before it, on every device, and can be tried again. The half that was done used to go out to the whole league.",
	},
	{
		n: 2372,
		date: "2026-12-28",
		text: "Shared leagues: a phone could get stuck for the rest of the draft, or of free agency, when its GM changed something in the same second it started the next step. That can't happen any more.",
	},
	{
		n: 2371,
		date: "2026-12-28",
		text: "Shared leagues: a day with college games in it, simmed on a bad connection, is saved and lined up for the league right away. It used to wait for the cloud first, and a signing a league mate made in that time could leave the same free agent on two different teams on two devices.",
	},
	{
		n: 2370,
		date: "2026-12-28",
		text: "Shared leagues: when a device's live updates went quiet, as phones' do, it kept asking its own old picture of the league instead of the cloud. That could end in \"Cloud sync did not finish uploading\", a change queued for minutes, or a phone a game or two behind. Now it really asks the cloud: before every sim, when somebody else's change got there first, when you open the app again, and whenever it has heard nothing for half a minute.",
	},
	{
		n: 2369,
		date: "2026-12-28",
		text: "3D: dunks don't all look alike any more. Players learned 18 more dunks from NBA film (off one foot or two, one hand or both, reverses, pumps, big swings, long hangs on the rim), and every dunk except alley-oops and 360s is now a mix of two real ones, one of them the player's own way of dunking.",
	},
	{
		n: 2368,
		date: "2026-12-28",
		text: "Import Players opens league files of any size now, on phones too. A big one used to run the page out of memory. It also opens the real-player roster files people share, which used to crash it.",
	},
	{
		n: 2367,
		date: "2026-12-28",
		text: "3D: defenders start out at a shooter before the pass to him is thrown, the way NBA defenders do. They used to wait until the ball was in the air. Help defenders on the far side also stand closer to the rim now.",
	},
	{
		n: 2366,
		date: "2026-12-28",
		text: "Shared leagues: a player released and signed again while the device in charge of simming was offline for a moment could stay a free agent on that device, and the others could stop getting updates because of it. That can't happen any more, and a device that got stuck like that now catches up by itself.",
	},
	{
		n: 2365,
		date: "2026-12-28",
		text: "Exporting and importing work for leagues of any size now, 10 GB and up included, on phones too. The page no longer runs out of memory on a big file. If a device doesn't have room for a league it says so, and an import that gets cut off never harms the leagues already there. Keep the game open on your screen until a big one is done.",
	},
	{
		n: 2364,
		date: "2026-12-28",
		text: "3D: on passes thrown with one hand, the passer's arm follows through after the ball. It used to snap off the ball the moment he let it go.",
	},
	{
		n: 2363,
		date: "2026-12-28",
		text: "A league with college takes a good deal less of a phone's memory, which leaves more room for 3D games.",
	},
	{
		n: 2362,
		date: "2026-12-28",
		text: "Leagues with their own server: if your connection drops right as you press something like One day, the game checks whether the server got it before trying again, so it's no longer called failed when it went through, and no day is simmed twice because of it.",
	},
	{
		n: 2361,
		date: "2026-12-28",
		text: "Shared leagues: everybody ends up with the same league, whatever happens to a phone in the middle of it. If two devices play the same game or day, the first one in the league counts and the other takes its own back whole, its players' stats and injuries too. An app closed right after a sim no longer keeps a result nobody else has. And a college game left over from a past date no longer keeps you from watching your own school's next one.",
	},
	{
		n: 2360,
		date: "2026-12-28",
		text: "3D games on phones: if a phone stays short of memory for half a minute with the whole game ready, the game takes a short break, clears the 3D out and comes back at the same play, with a plainer crowd and building.",
	},
	{
		n: 2359,
		date: "2026-12-28",
		text: "3D: on layups and floaters players now pick the ball up, take two real strides with it and go up off the second, like NBA players do. They used to jump off the very next step, still bent over their dribble.",
	},
	{
		n: 2358,
		date: "2026-12-28",
		text: "3D: players without the ball face the way NBA players do, learned from a whole championship game. A defender running back turns to watch the ball and backpedals about as often as a real one, and turns to sprint when he has to. Teammates open up to the ball as they move instead of staying half turned.",
	},
	{
		n: 2357,
		date: "2026-12-28",
		text: "Jump shots in 3D games look like NBA jump shots now. Every player has learned to shoot from forty real shots on film: the ball is up at his forehead while his knees are still bent, his legs and arm go off together, and he holds his follow-through. Every man has his own way of it, on threes, pull-ups, fadeaways and free throws.",
	},
	{
		n: 2356,
		date: "2026-12-28",
		text: "3D: defenders run out at a shooter and contest the shot the way they learned from film of real players. They leap out of the run, stretch a hand at the ball, trail a leg, and land in stride, instead of a stiff little hop with one knee up.",
	},
	{
		n: 2355,
		date: "2026-12-28",
		text: "3D games on phones: a phone that runs short of memory in the middle of a game no longer pushes on until the page closes. The game plays as far as it is ready, shows the loading screen while the rest gets ready, then comes back where it was. On the league's clock you see the 2D court meanwhile. For the next day that phone gets its games ready before they start.",
	},
	{
		n: 2354,
		date: "2026-12-28",
		text: "3D: the man guarding the ball now moves by himself too, the way he learned from film of real NBA defenders: low, bent at the hips, feet wide, sliding and backing up with the dribbler. Players sprint and backpedal better for the same reason, and their feet slide less when they run.",
	},
	{
		n: 2353,
		date: "2026-12-28",
		text: "3D games take less of a phone's memory while they are being built, and get built a little sooner.",
	},
	{
		n: 2352,
		date: "2026-12-28",
		text: "College: the buttons for yesterday's and today's games open the right days again. When a game from the night before hadn't been played, both opened a day early.",
	},
	{
		n: 2351,
		date: "2026-12-28",
		text: "Players in 3D games keep their bodies apart like NBA players do. The man guarding the ball no longer stands belly to belly with the dribbler, and defenders going for a rebound spread out around the rim, where before they often ended up standing inside each other.",
	},
	{
		n: 2350,
		date: "2026-12-28",
		text: "Shared leagues: a game can't get stuck anymore. A game you sim while the league is simming others goes up right after, instead of being refused as somebody else's. If a sim fails or your app closes in the middle of it, the game is free again at once or within 2 minutes, not 10 or longer. And the message says what's really going on when a game can't be simmed yet.",
	},
	{
		n: 2349,
		date: "2026-12-28",
		text: "3D games on phones should stay smoother while the rest of the game is still being built. In Key Plays, the stretches nobody will see are built a much lighter way, and when the picture starts to fall behind, the building waits for it. Live games come up ready for the play that is on, instead of stuttering through their first seconds.",
	},
	{
		n: 2348,
		date: "2026-12-28",
		text: "3D: when a shot goes up, players no longer stop dead. They go on the way NBA players do, learned from 14,000 real shots: teammates turn and jog back or crash in, defenders close in on the rim, and once the rebound is had everybody runs up the floor from however he was already going.",
	},
	{
		n: 2347,
		date: "2026-12-28",
		text: "The crowd in 3D games is made of real-looking people now: faces, beards, long hair, caps, jerseys with numbers, suits, folded arms. It runs just as fast as before, and phones have less to download.",
	},
	{
		n: 2346,
		date: "2026-12-28",
		text: "The lead-in before a 3D game is now that broadcast's own pregame show. With Real Team Info on, every local broadcast and national night puts up its own graphics about this game: who's hurt, who's hot, streaks, the standings, team leaders, and each star's name with what he's done lately. Dallas, Phoenix, Portland and Utah have their real titles now, and the announcers who stood there without talking are gone.",
	},
	{
		n: 2345,
		date: "2026-12-28",
		text: "Ball handlers in 3D games carry their bodies like NBA players do. With a defender close, or going at the basket, they get down low with the chest out over the ball. Bringing it up alone they run up tall. Before, they were in the same half crouch all game.",
	},
	{
		n: 2344,
		date: "2026-12-28",
		text: "A number that is only pre-retired now looks like any other number on the player's page. The gold border is only for numbers that are really retired.",
	},
	{
		n: 2343,
		date: "2026-12-28",
		text: "The Pantheon has no more empty spots: each level shows only the players who have earned it, and grows as more do.",
	},
	{
		n: 2342,
		date: "2026-12-28",
		text: "Dribbling in 3D games looks more like the NBA's. The ball comes up as high as real players bring it: low with a defender close, up by the chest with nobody near, where before it was the same low bounce every time. Behind the back, the hand now wraps around the hip with the ball. On a hesitation he stands up tall as he slows, then drops down and goes, and players with better hands sell it more.",
	},
	{
		n: 2341,
		date: "2026-12-28",
		text: "Defenders in 3D games now react to a pass one by one, each at his own moment, the good ones sooner. Before, all five of them jumped into motion the instant the ball left the passer's hands.",
	},
	{
		n: 2340,
		date: "2026-12-28",
		text: "Open threes in 3D games come about the way they do in the NBA: the shooter gets to his spot early, his defender is off helping in the paint, and runs out at him as the pass comes. Better shooters are left alone less, and weaker defenders get caught farther away. Shots and results are the same as before.",
	},
	{
		n: 2339,
		date: "2026-12-28",
		text: "Ball handlers in 3D games attack more like NBA players do. They change direction and go at the basket at full speed more often, turn the corner harder off a screen, and wait up top until it's time to go instead of creeping in toward the hoop.",
	},
	{
		n: 2338,
		date: "2026-12-28",
		text: "New page, Season So Far (League menu, or under the Dashboard's headlines): everything that has happened this season, biggest first. A few sentences to catch you up, the top stories, breakouts, surprise teams and letdowns, award races, rookies, best games, trades and how each has turned out, then the year month by month. It updates as games are played, and once the season is over it's the review of the year. Past seasons work too.",
	},
	{
		n: 2337,
		date: "2026-12-28",
		text: "Key Plays in 3D games stutter less on phones while the rest of the game is still being built. The next play is now kept ready as each new part of the game comes in, where before that work was thrown away and done again all at once.",
	},
	{
		n: 2336,
		date: "2026-12-27",
		text: "Players without the ball in 3D games now move by themselves. They learned how from film of real players: no recordings are played, every step, turn and stop is made up as the game goes, so they stand, jog, cut and run back more like real players do. Dribbling, shooting and guarding the ball are as before. To turn it off: Global Settings, 3D Learned Movement.",
	},
	{
		n: 2335,
		date: "2026-12-27",
		text: "Players without the ball in 3D games now run around corners at speed the way NBA players do, curling and bending their runs. Before, they ran in straight lines and often stopped dead to go back the other way.",
	},
	{
		n: 2334,
		date: "2026-12-27",
		text: "A retired player's card now shows him in the jersey of the team he's known for, not the last one he played for. The Pantheon, the Hall of Fame and his own page all use the same one.",
	},
	{
		n: 2333,
		date: "2026-12-27",
		text: "Layups in 3D games are let go from where the shot was really taken. About one in three now goes up from 4 feet out or more with the player still on the run, as in the NBA. Before, every layup was taken right up under the rim. The ball also comes up in his hands more smoothly as he picks up his dribble to shoot.",
	},
	{
		n: 2332,
		date: "2026-12-27",
		text: "The Pantheon now fits on the screen: on a computer all five levels show at once, where the faces were far too big before. On a phone it is much shorter too.",
	},
	{
		n: 2331,
		date: "2026-12-27",
		text: "Defenders in 3D games now play to their ratings. A good one reacts sooner and stays in front of his man more often, and a weak one gets beaten more. When a layup or dunk goes in you can often see why: a defender watched the ball and lost his man, or the help came late, and weak defenders make those mistakes more often. Results don't change.",
	},
	{
		n: 2330,
		date: "2026-12-27",
		text: "Players move more smoothly through floaters, hook shots and falls in 3D games: a man knocked down after a floater or layup no longer snaps around in an instant, the off hand no longer whips away from the ball on a hook, his foot no longer jumps as he turns and goes up, and his arm comes down after a shot as quickly as a real player's.",
	},
	{
		n: 2329,
		date: "2026-12-27",
		text: "Every league now has a Pantheon, under Players > Pantheon: its 96 best players ever on a pyramid of five levels, after Bill Simmons's Book of Basketball. It updates as you play and can be looked at as of any past season. Tap a player to open their page at its new Pantheon section, with where their points come from: titles, MVPs, their peak, the 42 Club and more.",
	},
	{
		n: 2328,
		date: "2026-12-27",
		text: "Floaters and hook shots in 3D games look like a real player's now. He used to go up stiff as a board with his arm stuck in the air until he was back on the floor, the same way every time. Now his body leans and turns as he shoots, his other arm drops off the ball and his shooting arm comes down after it goes, a little different every time. Floaters also come off a longer gather and a lower jump.",
	},
	{
		n: 2327,
		date: "2026-12-27",
		text: "Crossovers in 3D games now move like an NBA player's. The man with the ball gets low, plants his outside foot wide, throws his weight one way and pushes off the other, instead of tapping the ball across standing up. How hard he does it depends on how fast he is going, how close his defender is and how well he handles the ball.",
	},
	{
		n: 2326,
		date: "2026-12-27",
		text: "Retired players now wear the jersey from their own time everywhere they are drawn, not their old team's jersey of today: Bill Russell is in the 1960s Celtics jersey. In a league you already have, press Apply Team Info in League Settings once to bring in the old jerseys from before it began. Until then those players wear a plain one in their team's colors.",
	},
	{
		n: 2325,
		date: "2026-12-27",
		text: "Players about to be passed the ball in 3D games now bring their hands up to it as it gets to them, the way NBA players do. Before, they stuck both arms straight out more than half a second early and froze like that until it came.",
	},
	{
		n: 2324,
		date: "2026-12-27",
		text: "Defenders away from the ball in 3D games now know whom they are guarding. They stand open between their man and the ball with their back to the basket, the way NBA players do, and glance over at their man instead of only staring at the ball. Teammates waiting for a pass stand open to the ball and the rim.",
	},
	{
		n: 2323,
		date: "2026-12-27",
		text: "Steadier 3D is now on for everybody watching 3D games on a phone, and its switch in Global Settings is gone. It now takes about as much of a phone's memory as 3D games did without it.",
	},
	{
		n: 2322,
		date: "2026-12-27",
		text: "The referee's toss at the start of a 3D game now looks like a real one. He lifts the ball in both hands to just above his forehead, holds it still between the two centers, then pushes it straight up with one hand and gets out of the way.",
	},
	{
		n: 2321,
		date: "2026-12-27",
		text: "3D players running in for a layup, floater or dunk now push off a planted foot. Before, about 1 in 3 shots at the rim went up off nothing, with both legs trailing out behind. A slow layup from right under the rim also no longer uses a fast-break finish, and players no longer float or rush on layups: the gather and the time in the air are close to an NBA player's.",
	},
	{
		n: 2320,
		date: "2026-12-27",
		text: "Steadier 3D (Test) takes much less of a phone's memory than it did, and every 3D game on a phone takes a little less.",
	},
	{
		n: 2319,
		date: "2026-12-27",
		text: "Players in 3D games no longer freeze for a split second in the middle of a run and then jump ahead. A player who catches a pass on the run now slows down over his last steps and runs on out of it, instead of stopping dead on the spot.",
	},
	{
		n: 2318,
		date: "2026-12-27",
		text: "In 3D games, a made shot no longer shoots across the court after it goes through the hoop. The ball drops out of the net, bounces and slows down the way a real one does, and the player taking it out goes and gets it where it really is.",
	},
	{
		n: 2317,
		date: "2026-12-27",
		text: "Defenders contest jump shots in 3D games more like NBA players do. A defender's hand goes up sooner and right at the ball as the shooter lets it go, with a small, well-timed hop instead of a late, high jump. Makes, fouls and blocks are the same as before.",
	},
	{
		n: 2316,
		date: "2026-12-27",
		text: "The opening tip in 3D games is redone to look like a real one. The referee tosses the ball straight up between the two centers, they jump and one of them really tips it, and it goes back to a teammate who comes to meet it. The other players line up around the circle and behind it the way NBA teams do, and everybody gets moving once it is tipped. Overtime tips too.",
	},
	{
		n: 2315,
		date: "2026-12-27",
		text: "In 3D highlights, recaps and game stories, the crowd now starts each clip fresh. Fans, benches and the crowd noise no longer carry their cheering over from the clip before; they sit back down and react to the play you're watching.",
	},
	{
		n: 2314,
		date: "2026-12-28",
		text: "Layups in 3D games now look like real ones: each is one real NBA layup from start to finish, from the last steps through the finish to coming back down, picked to fit how the player is driving. There are 16 of them.",
	},
	{
		n: 2313,
		date: "2026-12-27",
		text: "Players no longer float sideways with their legs out behind them at the start of a clip in 3D highlights, recaps, game stories and scouting film. Each clip now begins with everybody on their feet where the play has them, instead of being flung there from wherever the last clip left them.",
	},
	{
		n: 2312,
		date: "2026-12-27",
		text: "3D Movement from Film (Test), still off by default: when a player catches a pass or takes a handoff and goes into a jump shot, he now plays all of it the way one real player did, from his run to the ball to his landing, instead of being put together from bits of several players. About 8 in 10 of those shots do so far.",
	},
	{
		n: 2311,
		date: "2026-12-27",
		text: "Missed shots in 3D games come off the rim more like real ones. Long threes bounce out farther, a ball knocked loose in a crowd goes out to the teammate it was tipped to instead of him running in for it, and offensive rebounders keep moving away from the basket with it. Who gets each rebound is still decided by the game itself.",
	},
	{
		n: 2310,
		date: "2026-12-27",
		text: "The scouting report that opens under a prospect on Draft Scouting (and on his own page) is redone, easier to read and with much more in it: his odds of becoming a superstar, an All-Star, a starter or less, three pros he plays like, his last 5 games, his games against Top 25 teams, where he ranks among the draft's prospects, and how each of his skills compares with prospects his size. The 3D film is still there, behind the play buttons.",
	},
	{
		n: 2309,
		date: "2026-12-27",
		text: "On computers, if one tab of the game freezes, opening the game in a new tab works again after a few seconds, without quitting the browser. Before, it stayed on Loading backend for as long as the frozen tab was open.",
	},
	{
		n: 2308,
		date: "2026-12-27",
		text: "3D games with 3D Movement from Film (Test) turned on no longer lock up the page. It happened where one built piece of the game runs into the next, about a minute or two in.",
	},
	{
		n: 2307,
		date: "2026-12-27",
		text: "Highlight stories are now saved. Every game's Story button keeps working for as long as its box score is saved, instead of disappearing after a week. Choose which games keep theirs with Auto-Save Stories in League Settings, next to Auto-Save Replays, with separate choices for college. Stories already gone can't come back. Also fixed: some highlight clips failing in their first second.",
	},
	{
		n: 2306,
		date: "2026-12-27",
		text: "Game previews on the Daily Schedule are rewritten to read like a real writer's. Each one tells the story of that game in a few sentences: a streak and when it started, a big lead that got away last night, a star back from injury, a race for a playoff spot, where a series stands. Playoff games are told by their series, and college tournament games by what is at stake, from the first round to the title game.",
	},
	{
		n: 2305,
		date: "2026-12-27",
		text: "3D Movement from Film (Test), still off by default: under the basket, players box out and fight for position the way real ones do, up on their feet with their hands on the man in front, instead of throwing an arm in the air and folding over. They also go straight from what they were doing into a box out or a screen, without standing up in between.",
	},
	{
		n: 2304,
		date: "2026-12-27",
		text: "3D Movement from Film (Test), still off by default: players' heads move on their necks the way real ones do. They nod and tip a little to either side as a player runs, cuts and gets down in a stance, instead of sitting stiff on top of the shoulders.",
	},
	{
		n: 2303,
		date: "2026-12-27",
		text: "3D Movement from Film (Test), still off by default: shooters hold their hand up after a jump shot for as long as real ones do, often a full second, instead of dropping it the moment the ball is gone. Free throw shooters bring the ball up past the forehead in one smooth motion, with no more dropping or flailing arms before and after. And players contesting a shot jump as high as real players do, not as high as they can.",
	},
	{
		n: 2302,
		date: "2026-12-27",
		text: "3D players' heads are slightly smaller, about 8%, everywhere players are shown in 3D. Everybody still stands at his listed height, so the rest of him is a touch bigger, and long hair still falls on the shoulders the way it did.",
	},
	{
		n: 2301,
		date: "2026-12-27",
		text: "3D Movement from Film (Test), still off by default: players no longer whip around as they catch a pass. They know where they are going to face next and start turning before the ball gets there, as fast as real players do. Overhead passes go by real players' arms now, and a ball handler with a man on him gets down lower.",
	},
	{
		n: 2300,
		date: "2026-12-27",
		text: "3D Movement from Film (Test), still off by default: players no longer jerk their head and chest around. Defenders standing in their stance did it over 100 times a minute, real players about 5 times. A real player's upper body stays put while his hips turn under him, and now theirs does too.",
	},
	{
		n: 2299,
		date: "2026-12-27",
		text: "In 3D games, the ball stays in a dunker's hand all the way into the rim. For a moment before a one-handed dunk it went on ahead of his hand.",
	},
	{
		n: 2298,
		date: "2026-12-27",
		text: "In 3D games, the ball now moves only by physics or by whatever touches it. In the air it only falls, off the floor, the rim and the glass it bounces the way it came, and it no longer turns, darts or stops on its own. Passes are really thrown, hands reach for a pass and give with it, dribbles go down and up under the hand, and on a handoff the ball goes straight from one player's hands to the other's. The same goes for replays, warm-ups and referees.",
	},
	{
		n: 2297,
		date: "2026-12-27",
		text: "3D Movement from Film (Test), still off by default: players no longer crouch, grab at their heads and fold over again and again at the free throw line and after whistles. While the ball is dead they stand easy, and go back to moving like the game film once it is live.",
	},
	{
		n: 2296,
		date: "2026-12-27",
		text: "3D Movement from Film (Test), still off by default: players standing around are calmer. They were shuffling their feet half again as often as real players do; now a planted foot stays put as long as a real player's does while his weight moves over it, and they step only as often as in real game film.",
	},
	{
		n: 2295,
		date: "2026-12-26",
		text: "3D Movement from Film (Test), still off by default: players set screens the way real ones do, learned from 43 screens in real game film, and defenders get around them the same way. Knees give on every landing and push off on every jump instead of stopping dead, walking players no longer lift their feet too high, they bend down to a loose ball instead of dropping to it, and a hand no longer folds up beside the head when somebody is close.",
	},
	{
		n: 2294,
		date: "2026-12-27",
		text: "In 3D games, a player who gets his own team's rebound comes away from the basket with it more like NBA players do, instead of charging in under it and standing there: misses bounce farther out to the players outside, who catch them on their feet or off the floor as often as in the NBA.",
	},
	{
		n: 2293,
		date: "2026-12-26",
		text: "In 3D games, jump shots leave the hand higher, the way NBA players shoot them. The ball rolls up the fingers and off the fingertips with the arm up over the shooter, instead of coming off the palm out in front of him. Players also jump about as high as in the NBA: around 9 inches on a three and 14 on a long two, some more and some less, instead of nearly the same on every shot.",
	},
	{
		n: 2292,
		date: "2026-12-26",
		text: "Oregon's arena is in 3D: Matthew Knight Arena in Eugene as it is this season, with the students' benches on their wall behind one basket, the open round scoreboard with the big O's standing in it and the yellow O under it, all at their real sizes, and its real section numbers. The Kilkenny Court floor is redrawn off pictures of the real one: every tree, the birds, and the lettering.",
	},
	{
		n: 2291,
		date: "2026-12-26",
		text: "Hawks home games in the 1973 to 1997 seasons are now played in the Omni in 3D: the roof of steel pyramids, the ring of orange seats, and the scoreboards it had, the old cube until 1984, the eight-sided one after it, and the cloths and black corner stands of its last two seasons.",
	},
	{
		n: 2290,
		date: "2026-12-26",
		text: "In 3D games, Key Plays and the Condensed game no longer cut to black between plays: the game speeds through what's in between at up to 100 times normal speed, players, clock and score included, and slows back down into the next play, so you can see how much time went by.",
	},
	{
		n: 2289,
		date: "2026-12-26",
		text: "In 3D games, hands meet what they go for. A dunker's hand stays on the ball until it is down in the rim, then grabs the iron, and his arm never goes up through the hoop. Fast-break dunks no longer sail past the rim or get thrown down from far away, a loose ball is picked up with both hands on it, and nobody reaches or hacks at the air anymore.",
	},
	{
		n: 2288,
		date: "2026-12-26",
		text: "With the test movement learned from game film on (3D Movement from Film (Test) in Global Settings, off unless you turn it on), defenders move like men playing defense. They move by film of players who were guarding somebody, and away from the ball they stand with their back to the basket and turn only part of the way to the ball, the way NBA defenders do.",
	},
	{
		n: 2287,
		date: "2026-12-26",
		text: "In 3D games, players move with more purpose. A teammate without the ball holds his line when he runs and stands still as much as NBA players do, instead of changing direction for no reason, and defenders no longer keep shifting back and forth in front of the ball.",
	},
	{
		n: 2286,
		date: "2026-12-26",
		text: "With the test movement learned from game film on (3D Movement from Film (Test) in Global Settings, off unless you turn it on), every pass is really thrown: the player's hands bring the ball back and drive it straight along the way it flies, quick passes off the dribble too, instead of the ball leaving hands that were hardly moving. Shots leave the hand the same way.",
	},
	{
		n: 2285,
		date: "2026-12-26",
		text: "The test movement learned from game film, off unless you turn on 3D Movement from Film (Test) in Global Settings, keeps players' feet on the floor: they glide along with both feet hanging in the air far less. At a walk and a jog one foot or the other is down nearly as often as a real player's.",
	},
	{
		n: 2284,
		date: "2026-12-26",
		text: "In 3D games, fast breaks are run more like the NBA's: the ball is pushed up the floor and given up near the basket more often, instead of thrown over everybody to a teammate running in for a layup, and a player who wins the ball takes off with it sooner.",
	},
	{
		n: 2283,
		date: "2026-12-26",
		text: "Iowa's arena is in 3D: Carver-Hawkeye Arena in Iowa City as it is this season, its one big oval of seats sunk in the ground under the white trusses and round gold ducts, with this season's scoreboard and the long boards over the seats at their real sizes, the students' stand behind the basket, and its real section letters.",
	},
	{
		n: 2282,
		date: "2026-12-26",
		text: "Ohio State's 3D arena is checked against photos taken inside it: the center scoreboard is a foot and a half wider and hangs a little higher, with the building's name standing on it in its real letters, the pale rim round its foot, and its open underside with the school's logo; and the sections' numbers are up on the suite level and over the lower rows.",
	},
	{
		n: 2281,
		date: "2026-12-26",
		text: "The test movement learned from game film, off unless you turn on 3D Movement from Film (Test) in Global Settings, has steadier feet: a player standing still keeps his feet planted instead of taking little steps all the time. It also has more real jump shots in it, and arms no longer snap when a player puts the ball down off a catch.",
	},
	{
		n: 2280,
		date: "2026-12-26",
		text: "The Suns' old home is in 3D: Arizona Veterans Memorial Coliseum, in every Suns home game through the 1991-92 season, with its saddle roof, its orange-red and gold seats, the scoreboard cube of the 1980s with the phoenix mural behind it, and the long boards with a video screen at each end from 1988-89 on.",
	},
	{
		n: 2279,
		date: "2026-12-26",
		text: "The test movement learned from game film, off unless you turn on 3D Movement from Film (Test) in Global Settings, is calmer: a player standing still holds his stance instead of fidgeting, nobody throws a hand up at nothing, and players no longer twist round after every pass.",
	},
	{
		n: 2278,
		date: "2026-12-26",
		text: "In 3D games, players near the basket no longer stand there with the ball on their back to a defender as often: passes go inside to somebody who only passes it out again as often as in the NBA, and a player who gets his own team's rebound moves the ball on sooner.",
	},
	{
		n: 2277,
		date: "2026-12-26",
		text: "Ohio State's arena is in 3D: the Schottenstein Center in Columbus as it is this season, with its three rings of burgundy seats, the new center scoreboard and the four new boards over the corners at their real sizes, this season's floor, and its real section, row and seat numbers.",
	},
	{
		n: 2276,
		date: "2026-12-26",
		text: "The test movement learned from game film, off unless you turn on 3D Movement from Film (Test) in Global Settings, is much smoother: the ball leaves a shooter's hands in one motion, passes are wound up and thrown the way NBA players throw them, legs hang under a player in the air, and knees, feet and shoulders jerk far less.",
	},
	{
		n: 2275,
		date: "2026-12-26",
		text: "Jerseys in 3D fit like real ones on every team: the straps are wider and lie on the shoulders instead of standing off them, the collar goes round the neck in one clean line with no ragged edges, the trim is even, and the cloth has some thickness to it.",
	},
	{
		n: 2274,
		date: "2026-12-26",
		text: "The Cavaliers' old home is in 3D: the Coliseum at Richfield, in every Cavs home game through the 1993-94 season, with its orange and rust seats, its two floors of suites, the scoreboard along the suites of the Miracle of Richfield years, and the big cube over the middle from 1985-86 on.",
	},
	{
		n: 2273,
		date: "2026-12-26",
		text: "In 3D games, players on offense start and stop more smoothly, the way NBA players do. Passes lead a player to where he's going, so he eases into the catch instead of running into it and stopping short, and players near the basket walk out of the lane in time instead of sprinting out as the three seconds run down.",
	},
	{
		n: 2272,
		date: "2026-12-26",
		text: "The test movement learned from game film, off unless you turn on 3D Movement from Film (Test) in Global Settings, has free throws from real playoff shooters, each player with one form of his own all game, and more real jumps at the shooter. Players stand flatter on their feet, and the court no longer stops now and then while a game is still being built.",
	},
	{
		n: 2271,
		date: "2026-12-26",
		text: "After a missed shot in 3D games, the shooting team gets back on defense the way NBA teams do: players come out of the corners and up the floor as soon as they see the other team has the ball, and keep running, so fast breaks meet more defenders.",
	},
	{
		n: 2270,
		date: "2026-12-26",
		text: "Maryland's arena is in 3D: the Xfinity Center in College Park as it is this season, with the student wall behind the right basket, the new scoreboard at its real size, the club armchairs behind the other basket, and its real section, row and seat numbers.",
	},
	{
		n: 2269,
		date: "2026-12-26",
		text: "Every draft prospect in college has a scouting report: his strengths and weaknesses with his ratings, his shooting by zone, a pro comparison, and his own plays that show each one, in 3D from the games he played. It's on his page, and in Draft Scouting under the arrow by his name. Plays are kept from the games played from now on.",
	},
	{
		n: 2268,
		date: "2026-12-26",
		text: "In 3D games, teammates give the man with the ball more room near the rim, close to as much as in the NBA. When he drives, one of them still cuts in behind him, but two at once is much rarer, and men in the corner stay there. After an offensive rebound, the rebounder moves out from under the rim with it more often.",
	},
	{
		n: 2267,
		date: "2026-12-26",
		text: "The test movement learned from game film, off unless you turn on 3D Movement from Film (Test) in Global Settings, got a big update: players throw and catch the ball with their hands on it, a jump shot is one real shot from start to finish, and feet stay where they land.",
	},
	{
		n: 2266,
		date: "2026-12-26",
		text: "The Tale of the Tape is gone from 3D game lead-ins. The camera now stays on the players warming up, with nothing over them.",
	},
	{
		n: 2265,
		date: "2026-12-26",
		text: "The Bucks' first home is in 3D: the Milwaukee Arena, later the MECCA, in every Bucks home game of the 1968-69 to 1987-88 seasons, with its own scoreboard over the middle, its stepped arch roof, its real section numbers, and the painted MECCA floor from 1977-78 on.",
	},
	{
		n: 2264,
		date: "2026-12-26",
		text: "3D games use less of a phone's memory: each part of a game used to leave a copy of the game's own code behind once it was built, more and more of them as the game went on. That means fewer slow spells and page reloads late in a game.",
	},
	{
		n: 2263,
		date: "2026-12-26",
		text: "In 3D games with real Team Info, the lead-in now opens like the broadcast the game is on: its own title, matchup screen, wipes and player cards, for each national network, each team's own local broadcast and college networks. Press Apply Team Info again to get them. Leagues without Team Info keep the usual opening.",
	},
	{
		n: 2262,
		date: "2026-12-26",
		text: "Face Aging: made-up players now visibly get older, the way real ones do. Young players look more serious, big hair is often cut short around thirty, hairlines go back a little, lines deepen, and more veterans smile, wear a headband or shave their heads. Players already in your league change from the next preseason on. Sons and brothers get more natural faces, running Face aging in the Danger Zone twice no longer ages anybody twice, and a player's eyes keep their color in 3D as he ages.",
	},
	{
		n: 2261,
		date: "2026-12-26",
		text: "Jerseys: the maker's logo by a player's neck is drawn whole and in its real shape on player pictures and on the 3D players, and with the updated Team Info file every NBA jersey since 2017-18 wears its team's real sponsor patch of that season. In a real league, reload Team Info in Global Settings and press Apply Team Info to get them.",
	},
	{
		n: 2260,
		date: "2026-12-26",
		text: "In 3D games, how players run, dribble, pass and shoot is back to how it looked yesterday. The new movement learned from game film isn't finished yet. To see how it's coming along, turn on 3D Movement from Film (Test) in Global Settings.",
	},
	{
		n: 2259,
		date: "2026-12-26",
		text: "Faces: a new real players league keeps the faces Player Photos lists for real players exactly as they are, instead of aging them on the way in. Hair you color brown on a made-up player stays that color. And Face aging in the Danger Zone starts on the players your Face Aging setting is for.",
	},
	{
		n: 2258,
		date: "2026-12-26",
		text: "3D games no longer freeze for seconds while your phone is still building them. They also come up to a second sooner, and Key Plays sits on a black screen less while it waits for the next play.",
	},
	{
		n: 2257,
		date: "2026-12-26",
		text: "3D games: the Rockets now play their 1976 to 2003 seasons in their old home, the Summit (the Compaq Center from 1998), built to real size from photos and its own seating chart: orange, red, gold and plum seats that turn navy in 1999, a scoreboard and three screens at each end instead of one over the floor, the lit signs along the upper level, the sky boxes and the cage of speakers over center court.",
	},
	{
		n: 2256,
		date: "2026-12-26",
		text: "In 3D games, more of the shooter's teammates go in to the rim for the rebound as a shot goes up, close to as many as in the NBA. On fast breaks they now run in with the ball instead of pulling up behind it.",
	},
	{
		n: 2255,
		date: "2026-12-26",
		text: "Florida plays its 3D home games in the O'Connell Center, Tower Hill Arena this season, built to its real sizes: eight straight sides under a high folded roof, blue seats, red ways in all the way round between the two decks, and the club's long red wall. The hanging scoreboard is in at its real size and height, with the arena's name standing on top, and so are the video screens in the corners. The real section numbers and rows are used. In seven older arenas, rows in a few sections round a corner are now numbered right too.",
	},
	{
		n: 2254,
		date: "2026-12-26",
		text: "Three new advanced stats: RAPM, EPM and DARKO, each split into offense and defense, on Player Stats, League Leaders, player pages and Compare Players. All are points per 100 possessions better than an average player, worked out from who was on the floor together all season. RAPM uses only the scoreboard, EPM adds the box score, and DARKO uses a player's whole career and age to say how good he is right now. They start with this season.",
	},
	{
		n: 2253,
		date: "2026-12-26",
		text: "The Players traded away window on the trade screens is much simpler: it says right away whether there is a mood penalty, with a bar that shows how close the team is to one. Tap a season to see its players. The new ? explains the whole trade penalty: when it starts, how much each player counts, and how bad it gets.",
	},
	{
		n: 2252,
		date: "2026-12-26",
		text: "In 3D games, players on offense start and stop more smoothly, the way NBA players do. Passes lead a player to where he's going, so he eases into the catch instead of running into it and stopping short, and players near the basket walk out of the lane in time instead of sprinting out as the three seconds run down.",
		quiet: true,
	},
	{
		n: 2251,
		date: "2026-12-26",
		text: "In real-players leagues, the Pacers play their 3D home games from 1975 to 1999 in Market Square Arena, to its real sizes: a round building under a dome, two rings of seats with the upper one climbing highest along the sides, the section numbers on the round wall, the ring of lights over the court and the big doors behind one basket. The seats are orange until 1995 and navy after. The early scoreboard is all lamps, with signs on a square turned cornerwise under it; from 1985 on there is one with a picture in its middle, video screens at both ends and a board with every player's fouls and points.",
	},
	{
		n: 2250,
		date: "2026-12-26",
		text: "In 3D games, passes over a defender now always leave from over the passer's head.",
		quiet: true,
	},
	{
		n: 2249,
		date: "2026-12-26",
		text: "Creighton plays its 3D home games in the CHI Health Center in Omaha, built to its real sizes: grey seats all the way round, suites along both sides, and an upper deck that goes up highest on the far side. The new wraparound scoreboard is in too, with the building's name standing on top. The real section numbers and rows are used, and the court is blue all the way to its edge, with the long press tables down both sides of the floor.",
	},
	{
		n: 2248,
		date: "2026-12-26",
		text: "In 3D games, players' arms on passes and catches now move the way real NBA players' did on game film: chest passes, bounce passes, passes over the top, one hand or two, and how they reach out for a pass and bring it in.",
		quiet: true,
	},
	{
		n: 2247,
		date: "2026-12-26",
		text: "In 3D games, the player bringing the ball up now looks up the floor: he throws it ahead to an open teammate out on the wing about as often as NBA players do. On fast breaks, a player who scores on his own brings it up himself more often, and passes for a layup are less often long throws from the other end.",
	},
	{
		n: 2246,
		date: "2026-12-26",
		text: "In 3D games, teams set about as many screens for the player with the ball as NBA teams do. The player with the ball now waits for the screen and goes right at it, one comes in time for a shooter to use, and teammates move out of the way sooner, so there is less of a crowd around the ball.",
	},
	{
		n: 2245,
		date: "2026-12-26",
		text: "In 3D games, the player with the ball now moves the way real NBA players did on game film too: dribbling, holding it, rising into jump shots, and catching and throwing passes. Players on the run also no longer skip about one step in four.",
		quiet: true,
	},
	{
		n: 2244,
		date: "2026-12-26",
		text: "In real-players leagues, the Mavericks play their 3D home games from 1981 to 2001 in Reunion Arena, to its real sizes: two rings of seventeen rows right round the floor, pale walls with every section's number behind them, the dark way in for trucks in one corner and the web of steel under the roof, with the real sections and rows. Until 1993 the seats are blue with green rows, then all dark green. The blue scoreboard over the court has colored lamps in its middle in the 1980s and a video screen from 1992 on, with every player's fouls and points.",
	},
	{
		n: 2243,
		date: "2026-12-26",
		text: "In 3D games, players take step-back jumpers as often as NBA players do, threes above all: they go at their man, plant and hop back for the shot, moving the way real NBA players did. Which shots go in hasn't changed.",
	},
	{
		n: 2242,
		date: "2026-12-26",
		text: "Virginia plays its 3D home games in John Paul Jones Arena, to its real sizes: navy seats in a horseshoe, suites along both sides, one deep upper deck above them, and at the open end the brick wall of tall windows over the student stand. The new scoreboard is in too, four screens leaning in with a lit band around the top. The real section numbers and row letters are used.",
	},
	{
		n: 2241,
		date: "2026-12-26",
		text: "In real-players leagues, the Trail Blazers play their 3D home games from 1971 to 1995 in Memorial Coliseum, to its real sizes: blue seats down low and red ones above the walkway, more of them along the sides than behind the baskets, the curved concrete wall round the floor, the round section numbers and the flat ceiling hung over it all, with the real sections. The 1970s and 1980s have the small grey scoreboard; from 1990 on the ceiling is open over the court, with the cube of video screens and the board of every player's fouls and points up at one end.",
	},
	{
		n: 2240,
		date: "2026-12-26",
		text: "In 3D games, players bringing the ball up use the whole floor the way NBA players do, instead of drifting to the middle: up one side, around, or down the wing. A player thrown the ball on the run catches it out on his wing and takes it in, and whoever threw it follows the play up.",
	},
	{
		n: 2239,
		date: "2026-12-26",
		text: "BYU plays its 3D home games in the Marriott Center: one big blue bowl dug into the ground, 27 rows down low and 19 more above the walkway all the way round, the ways in at the corners down on the floor, the press table along the far side, and the scoreboard with BRIGHAM YOUNG lit on the ring over its four screens, all to their real sizes and with the real section numbers. Some other schools with 18,000 seats or more play in the same building in grey.",
	},
	{
		n: 2238,
		date: "2026-12-26",
		text: "In 3D games, the ball goes in to a player near the basket and back out to an open shooter more often, closer to how often it does in the NBA. Shooters also let it go sooner after they catch it, instead of holding it a moment too long.",
	},
	{
		n: 2237,
		date: "2026-12-26",
		text: "The SuperSonics play their old 3D home games in their real buildings: KeyArena from 1996 to 2008, with its red seats, the row of suites under the lit ring, the eight-sided scoreboard with SEATTLE CENTER down its corners and the big tent of a roof, and the Seattle Center Coliseum before it (1968 to 1978 and 1986 to 1994), the same roof right over the last rows, with the scoreboards of its years.",
	},
	{
		n: 2236,
		date: "2026-12-26",
		text: "Texas Tech plays its 3D home games in United Supermarkets Arena: red seats all the way round in eight straight sides, the walk between the two lower levels, the suites and the open concourse behind them, the upper level with its corners cut open and a screen in each one, and the scoreboard with the arena's name lit over its four screens and the Double T folded round its corners, all to their real sizes and with the real section and row numbers. Some other schools with 15,000 to 18,000 seats get the same building in gray.",
	},
	{
		n: 2235,
		date: "2026-12-26",
		text: "In 3D games, players without the ball now move the way real NBA players do. How they run, slow down, turn, slide and stand comes from real game film, each stretch picked to fit where that player is going, in place of steps made up by hand. Two players side by side no longer move alike.",
		quiet: true,
	},
	{
		n: 2234,
		date: "2026-12-26",
		text: "In real-players leagues, the Kings play their 3D home games from 1989 to 2016 in their old arena in Natomas, to its real sizes: red seats down low and blue ones behind them, the boxes of red chairs at the front of the upper level, the white roof on its blue trusses, and the real section numbers. It goes by the name it had that season: ARCO Arena, Power Balance Pavilion or Sleep Train Arena. The scoreboard over the court lists every player on the floor with his fouls and points, and the boards in the corners show rebounds, steals, blocks and shooting. The lit signs along the upper level change with the years.",
	},
	{
		n: 2233,
		date: "2026-12-26",
		text: "In 3D games, the player with the ball no longer wanders back out toward half court with it. He holds his ground while a screen comes, and players who just passed stay with the play.",
	},
	{
		n: 2232,
		date: "2026-12-26",
		text: "Alabama plays its 3D home games in Coleman Coliseum as it is this season: the two tall banks of crimson seats, the lower ends and corners with the ways out through them, the walls that say WHERE LEGENDS ARE MADE, the barrel roof in pale strips, the lit ALABAMA and ROLL TIDE band over the right end, and the new scoreboard, one screen all the way round with four more under it, all to their real sizes and with the real section, row and seat numbers. Some other schools with 15,000 to 18,000 seats get the same building in gray. Phones also have less to draw in 3D arenas: fans out of the picture are left out.",
	},
	{
		n: 2231,
		date: "2026-12-26",
		text: "At the end of 3D games, players do what NBA players do, each his own way. The one with the ball might walk with it, hand it to a referee, let it bounce, take a shot for fun or, once in a while, throw it up high. Most wins are just hand slaps with teammates and a word with the other team. Close ones get more emotion, losing on the last shot hurts, and in the middle of a playoff series most players go straight off.",
	},
	{
		n: 2230,
		date: "2026-12-26",
		text: "3D games on phones no longer skip a few pictures just before each cut to the next key play or replay. The next play used to be made ready all at once in the last moments before the cut. Now that is spread over the whole play before it.",
	},
	{
		n: 2229,
		date: "2026-12-26",
		text: "In 3D games, players throw far fewer long passes over the defense, close to how many NBA teams throw. They come nearer to each other before the ball is thrown, and a player who has just passed moves on instead of getting it straight back.",
	},
	{
		n: 2228,
		date: "2026-12-26",
		text: "In real-players leagues, the Pistons play their 3D home games from 1989 to 2017 in the Palace of Auburn Hills, to its real sizes: the open suites with red chairs between two rings of plum seats, the upper level under a last ring of suites, and the real section numbers. It changes as the building did: the scoreboard between four tall posts through 1999, the one with four screens after it, the lit board along the upper level from 2005, and from 2015 the giant scoreboard built like an engine.",
	},
	{
		n: 2227,
		date: "2026-12-26",
		text: "In 3D games, a man backing his defender down near the basket has more room. His teammates clear his side of the floor before the pass gets to him, and stay out of his way while he works.",
	},
	{
		n: 2226,
		date: "2026-12-25",
		text: "3D games no longer stop for a moment at each shot, basket and rebound, or just after a cut. The picture used to wait there for the play-by-play to catch up, which looked like small stutters, most of all on phones with Steadier 3D on. Now it goes straight on, and each line shows up as the play happens.",
	},
	{
		n: 2225,
		date: "2026-12-25",
		text: "Iowa State plays its 3D home games in Hilton Coliseum: the ring of red seats over its concrete front, the pulled-out rows and benches under it, the ways out through the corners with a screen over each, the open walk behind it with HILTON MAGIC on the wall, the deep balcony right round under a ceiling of wood planks, and the 2024 scoreboard, one screen all the way round with its name lit on top, all to their real sizes and with the real section and row numbers. Some other schools with 12,500 to 15,000 seats get the same building in gray.",
	},
	{
		n: 2224,
		date: "2026-12-25",
		text: "In real-players leagues, the Warriors play their 3D home games from 1972 to 2019 in their old arena in Oakland. Through 1996 it's the original round hall with its cable roof and drum scoreboard. After that it's the rebuilt one, later Oracle Arena, with an upper level, suites and, from 2013, a new scoreboard. Both have their real sizes, section and row numbers, and the signs seen in photos.",
	},
	{
		n: 2223,
		date: "2026-12-25",
		text: "In 3D games, team defense looks more like the NBA's. A man backing his defender down near the basket gets to go one on one more often, with the other defenders staying home until he makes his move. Running back, defenders pick up whoever is closest and trade men on the way, so two of them end up on the same man less often and the lane is closed sooner.",
	},
	{
		n: 2222,
		date: "2026-12-25",
		text: "Auburn plays its 3D home games in Neville Arena: the eight-sided bowl of orange seats with the AU in navy ones behind the left basket, the rolled-out rows under it on all four sides, the ways out through the corners, the balcony with the ribbon board right round, and the big round scoreboard, all to their real sizes and with the real section and row numbers. Some other schools with 8,500 to 10,500 seats get the same building in gray.",
	},
	{
		n: 2221,
		date: "2026-12-25",
		text: "On iPhones with Steadier 3D (Test) on, the small stutters still left in 3D games should be gone or much rarer. Safari took a few extra milliseconds to pass on about one frame in five, so some stayed up too long and the next too short. Each frame is now finished whole ahead of time and only swapped in at its moment.",
	},
	{
		n: 2220,
		date: "2026-12-25",
		text: "In 3D games, players without the ball no longer drift back to half court in the middle of a possession. They make room to the side and stay with the play.",
	},
	{
		n: 2219,
		date: "2026-12-25",
		text: "The Spectrum in Philadelphia is in 3D games, for the 76ers' seasons there, 1968 to 1996. It's built to its real size from photos: two levels of dark red seats at first, a third hung over them from 1973. The cream-framed scoreboard of the 1970s gives way to ArenaVision and its six screens in 1987, lit signs run round the balcony from 1983, and it becomes the CoreStates Spectrum in 1995. You can pick a seat by its real section.",
	},
	{
		n: 2218,
		date: "2026-12-25",
		text: "Michigan plays its 3D home games in the Crisler Center: the two rings of navy seats, the walk between them under its wall of light wood, the students' rolled-out rows behind the benches, the tunnel with the maize M's and the eight-sided scoreboard with CRISLER ARENA in lights, all to their real sizes and with the real section and row numbers. Some other schools with 12,500 to 15,000 seats get the same building in gray.",
	},
	{
		n: 2217,
		date: "2026-12-25",
		text: "In 3D games, players hand the ball off about as often as NBA teams do: a teammate runs over, takes it out of the hands of the man who has it, and goes. Players also stand holding the ball for five seconds or more less often.",
	},
	{
		n: 2216,
		date: "2026-12-25",
		text: "In 3D games, players no longer get flung across the floor. A few seconds into a trip up the floor, a player who was far from where he had to be could get there at up to twice a real sprint. Now he sets off in time. Players also stop running up the floor once their team has thrown the ball away, and a late man waits until he is out of bounds before he throws the ball in.",
	},
	{
		n: 2215,
		date: "2026-12-25",
		text: "The Lakers' old Forum in Inglewood is in 3D games, for the seasons they really played there, 1968 to 1999. It's built to its real size from photos: the round hall under its hanging roof, gold seats on one side and orange ones on the other. Three scoreboards hang there over the years, as in life, the last one with a picture and all ten players' points and fouls, and it becomes the Great Western Forum in 1989. You can pick a seat by its real section.",
	},
	{
		n: 2214,
		date: "2026-12-25",
		text: "On phones with Steadier 3D (Test) on, there should be fewer of the small stutters still left in 3D games. The part that puts each frame on the screen kept its own time, and some phones woke it a moment late a couple of times a second. Now the screen itself wakes it for every frame.",
	},
	{
		n: 2213,
		date: "2026-12-25",
		text: "Texas plays its 3D home games in the Moody Center, built from photos of the real one: one big bowl of seats with a ribbon board all the way round, the suites under long pale panels that lean in to the roof, the open end with its tables and tall columns, and the scoreboard with four screens that lean out over the floor. Pick your seat by its real section. With the Team Info file (press Apply Team Info again), it is in Texas's burnt orange, with Hook 'Em, Horns on the walls and the lit Moody Center sign over the screens. Some of the other schools its size play in one like it, in grey.",
	},
	{
		n: 2212,
		date: "2026-12-25",
		text: "In 3D games, more players go to the rim when a shot goes up. Defenders drop toward the basket as they see the shot coming, instead of standing still until the ball is gone, and the teammate meant to go in for the rebound gets a clear way there. Big men catch their own team's misses closer to the basket, too.",
	},
	{
		n: 2211,
		date: "2026-12-25",
		text: "In 3D games, teammates go in at the rim behind a drive about twice as often, close to how often they do in the NBA. As a player beats his man, the one who screened for him rolls in after him, or somebody away from the ball cuts in for the pass or the rebound. Before, the other four mostly stood and watched him go.",
	},
	{
		n: 2210,
		date: "2026-12-25",
		text: "In 3D games set in the past, the Bulls play in the old Chicago Stadium from 1968 to 1994, and the Stags did before them: red seats and a red floor, two balconies right round, lamps on long wires under the arched roof. Its scoreboard changes with the years: clock hands first, lightbulbs from 1976, and from 1986 the big one with colored lamps that has every man on the floor's number, fouls and points.",
	},
	{
		n: 2209,
		date: "2026-12-25",
		text: "Houston plays its 3D home games in the Fertitta Center, built from photos of the real one: the ribbon board all the way round over the floor, a long screen over each basket instead of a scoreboard in the middle, the balcony with the Houston Cougars box in it, the club seats and tables, and The Cage and Whose House on the wall behind the students. Pick your seat by its real section. With the Team Info file (press Apply Team Info again), it is in Houston's own red with its real signs. Some of the other schools its size play in one like it, in grey.",
	},
	{
		n: 2208,
		date: "2026-12-25",
		text: "In 3D games set in the past, the Celtics play in the old Boston Garden from 1947 to 1995: its two steep balconies, the scoreboard with clock hands of the 50s and 60s and the lightbulb one that came after, and no screens or suites. New leagues with real players also show every arena's real name from their first season on.",
	},
	{
		n: 2207,
		date: "2026-12-25",
		text: "In 3D games, defenses leave the way to the rim open much less often: when somebody gets by his man, a teammate slides over into the lane the way NBA defenders do. Defenders getting back also spread out to their own men sooner instead of bunching up in the middle.",
	},
	{
		n: 2206,
		date: "2026-12-25",
		text: "Illinois plays its 3D home games in the State Farm Center, built from photos of the real one: a round hall under a folded concrete dome with a lamp at the foot of every rib, the students in front of the Orange Krush wall, suites with a ribbon board over them, rows of boxes behind one basket, the big scoreboard and a long board hung high over each side. Pick your seat by its real section. With the Team Info file (press Apply Team Info again), it is in Illinois's own colors. Some of the other schools whose arenas hold 15,000 or more play in the building too, in plain gray.",
	},
	{
		n: 2205,
		date: "2026-12-25",
		text: "3D games on a slow connection start with the arena around the court instead of in the dark, and no longer stop for a second or two as it comes in. Your device now keeps the arenas and the other 3D files after the first game that uses them, so later games start a lot sooner.",
	},
	{
		n: 2204,
		date: "2026-12-25",
		text: "On phones with Steadier 3D (Test) on, the small stutters in 3D games should be gone: each finished frame now goes to the screen on its own instead of through the page, which was a moment late about once a second. The first version of this flashed black for some this morning. That's fixed.",
	},
	{
		n: 2203,
		date: "2026-12-25",
		text: "In 3D games, players post up about as often as in the NBA now. They get to their spot by the lane, have the ball thrown in to them, and back their man down a dribble at a time before they turn and shoot over him or pass back out. It used to show only once or twice a game.",
	},
	{
		n: 2202,
		date: "2026-12-25",
		text: "On phones with Steadier 3D (Test) on, the small stutters in 3D games should be gone: each finished frame now goes to the screen on its own instead of through the page, which was a moment late about once a second while it updated the play-by-play.",
		quiet: true,
	},
	{
		n: 2201,
		date: "2026-12-25",
		text: "In 3D games, players bring the ball up the floor the way NBA players do: walking it up, they come up the middle and hold out top, and in a hurry they take a side, weaving on the way instead of running a straight line. A play now starts from the side the ball came up on, not always from the exact middle.",
	},
	{
		n: 2200,
		date: "2026-12-25",
		text: "In 3D games, the offense keeps both sides of the floor filled the way NBA teams do instead of drifting to one side, comes up wider after a rebound, and runs more screens away from the ball, with the man coming off one timing his run to it and fewer players crowding the ball.",
	},
	{
		n: 2199,
		date: "2026-12-25",
		text: "The kind of shot a player takes in close now matches the NBA's: hooks are down from about 15 a game to 5, dunks from about 18 to 10, and fadeaways and floaters come as often as the league's. It goes by who he is: big men go to the hook, guards float it, and some players use one far more than others. The play-by-play and 3D games go by the same shot, so when it says dunk, you see a dunk.",
	},
	{
		n: 2198,
		date: "2026-12-25",
		text: "In 3D games, players on offense move more smoothly in the half court: the men without the ball ease in and out of their runs the way NBA players do instead of starting and stopping sharply, and they slow into a catch. Players cutting off a screen still go hard.",
	},
	{
		n: 2197,
		date: "2026-12-25",
		text: "In 3D games, a team that gets a defensive rebound comes up the floor the way NBA teams do: the others are off as the ball is pulled down, running wide instead of up the middle in a bunch, the first pass is caught on the run, and the ball gets over half court a little sooner.",
	},
	{
		n: 2196,
		date: "2026-12-25",
		text: "In 3D games, the arenas of Kansas, UCLA, Michigan State, San Antonio and the Clippers have the aisles and ways in that were missing from their stands. When you pick a seat at Kansas, every part of the stands has its real section name.",
	},
	{
		n: 2195,
		date: "2026-12-25",
		text: "Offensive rebounds are played the way the NBA plays them: half the time the man who gets it goes straight back up, tipping it in or gathering it for a putback, and other times it is kicked out for a quick three. Before, the team nearly always started a new set. Scoring stays at the same level, big men don't get extra out of it, and 3D games show the tips and putbacks.",
	},
	{
		n: 2194,
		date: "2026-12-25",
		text: "In 3D games, a team that has just been scored on gets up the floor the way NBA teams do: the man nearest the ball takes it out of the net and throws it in a little sooner, still without rushing, while his teammates are already running wide up the floor instead of all coming through the middle.",
	},
	{
		n: 2193,
		date: "2026-12-25",
		text: "Six college arenas in 3D are their real size now, measured against photos: Kentucky, Wisconsin, Purdue, LSU, New Mexico State and Duke. Their stands were too big and too steep and their roofs far too high. New Mexico State has its real scoreboard, and the seats to watch from still have their real sections and rows.",
	},
	{
		n: 2192,
		date: "2026-12-25",
		text: "In 3D games, home teams sit at the bench they use in real life: Boston on the left as you see it on TV, Chicago on the right, the visitors on the other one. All 30 NBA arenas and every college arena built from a real one go by this season's games, and the baskets each half go with the benches.",
	},
	{
		n: 2191,
		date: "2026-12-25",
		text: "Villanova plays in the Finneran Pavilion in 3D: a pale roof of four peaks on big timber beams, blue seats rising in steps up into its corners, the students behind one basket, one round scoreboard low over center court and a screen over each corner. Pick your seat by its real section and row. Any school with an arena that size can get the building too, in plain gray.",
	},
	{
		n: 2190,
		date: "2026-12-25",
		text: "Syracuse plays in the JMA Wireless Dome in 3D: a football dome with the court at one end, 30,000 seats open round it, the other half of the building shut, and the huge board over the middle of the football field at its real size. Pick your seat by its real section and row.",
	},
	{
		n: 2189,
		date: "2026-12-24",
		text: "In 3D games, defenses getting back after a basket, a rebound or a steal spread out across the floor as wide as NBA ones do. Before, all five ran back in a narrow pack down the middle.",
	},
	{
		n: 2188,
		date: "2026-12-25",
		text: "More 3D players get to the rim as a shot goes up: defenders turn in for the rebound right with the shot, and teammates run on to the basket with a man driving to it, as NBA players do.",
	},
	{
		n: 2187,
		date: "2026-12-25",
		text: "3D offenses give the man with the ball as much room as NBA teams do: teammates stay spread early in a possession, and a screener stays out of the way until it is time to set the screen.",
	},
	{
		n: 2186,
		date: "2026-12-25",
		text: "Tennessee plays its 3D home games in Thompson-Boling Arena, built from photos of the real one: eight sides of dark seats rising to the pale roof trusses, the ribbon board all the way round, two floors of suites on one side, orange cloths over the corners, the new scoreboard with its curved screens and a board in each upper corner. With the Team Info file (press Apply Team Info again), it is in Tennessee's own colors. Some of the other schools whose arenas hold 18,000 or more play in a plain grey version, and you can watch from its real sections and rows.",
	},
	{
		n: 2185,
		date: "2026-12-25",
		text: "Another new 3D college arena: Louisville plays in the KFC Yum! Center, built from photos of the real one: a steep lower bowl and an upper deck right round, two floors of suites along the sides, a terrace of seats over one end and boxes over the other, two ribbon boards, the zigzag wall behind the top rows, and four big curved screens over center court with one more over each corner. With the Team Info file (press Apply Team Info again), Louisville plays in it in its own red. Some of the other schools whose arenas hold 18,000 or more play in a plain grey version, and you can watch from its real sections and rows.",
	},
	{
		n: 2184,
		date: "2026-12-25",
		text: "3D defenders settle down in the half court: they ease from spot to spot instead of starting and stopping hard over and over, and the man on the next player to get the ball stays with him instead of jumping off him.",
	},
	{
		n: 2183,
		date: "2026-12-25",
		text: "3D players look less stiff as they walk, jog and run: their hips swing round with each step against their chests, as NBA players' do.",
	},
	{
		n: 2182,
		date: "2026-12-25",
		text: "UConn plays in Gampel Pavilion in 3D: the round hall under its white dome of triangles, navy seats down low with benches over them, and no board over center court but a 120-foot wall of screen above each basket with UCONN HUSKIES in lights on top. Pick your seat by its real section and row. Any school with an arena that size can get the building too, in plain gray.",
	},
	{
		n: 2181,
		date: "2026-12-25",
		text: "3D games run a little lighter again, phones above all: the players, their hands and the nets take less work for every picture, and look exactly the same.",
	},
	{
		n: 2180,
		date: "2026-12-25",
		text: "Fixes for online leagues that run on their own server: your free agent and draft boards show up on all your devices right away and can't be wiped by tapping Board before they load, your board stays put in a fantasy draft, only the people who run a team now can see its board, Take back and More time only count for the pick you were looking at, and a new GM isn't marked ready because the last one was.",
	},
	{
		n: 2179,
		date: "2026-12-25",
		text: "College games in 3D have another new building: Arizona's McKale Center, one big bowl of navy seats round the floor, a ring of red ones up under a low lit ceiling, and four leaning screens between two round rings over center court. With the Team Info file (press Apply Team Info again), Arizona plays in it in its own navy and red. You can watch from its real sections and rows, and other schools its size play in a plain grey copy.",
	},
	{
		n: 2178,
		date: "2026-12-25",
		text: "Fixed: some 3D games could get stuck while they were being built and never start, or stop partway. It began with tonight's fast break update.",
	},
	{
		n: 2177,
		date: "2026-12-25",
		text: "3D defenders play more like NBA ones: they stay between their man and the basket, keep their feet calm instead of darting about, and leave fewer open lanes. Players now pump fake in set plays too, so a game has about as many fakes as an NBA one, and a defender up close sometimes jumps at it.",
	},
	{
		n: 2176,
		date: "2026-12-25",
		text: "Another new 3D college arena: Arkansas plays in Bud Walton Arena, built from photos of the real one: one steep bowl of eight sides on two decks, red seats, the ribbon board all the way round, the big steel roof trusses in the open, and four leaning screens over center court with tall black speakers curving up out of the top. With the Team Info file (press Apply Team Info again), Arkansas plays in it in its own colors. Some of the other schools whose arenas hold 18,000 or more play in a plain grey version, and you can watch from its real sections and rows.",
	},
	{
		n: 2175,
		date: "2026-12-25",
		text: "3D games that never finished loading since earlier tonight load again.",
	},
	{
		n: 2174,
		date: "2026-12-25",
		text: "Gonzaga's 3D home games are now in the McCarthey Athletic Center, built to its real sizes: the upper seats on the two sides only, the white steel over the floor, the scoreboard, and the wide screens behind the baskets. Other schools with about 6,000 seats can play in a plain version of it.",
	},
	{
		n: 2173,
		date: "2026-12-24",
		text: "In 3D games, a ball knocked out of bounds now always comes off the hand, knee or foot of the player who really touched it last. Now and then it used to change direction a few feet away from him, so it looked like the wrong team got the ball.",
	},
	{
		n: 2172,
		date: "2026-12-25",
		text: "In 3D games, offenses come up the floor after a rebound or steal more like NBA teams do: players far from the basket take off sooner, get farther up the court and spread wider by the time the ball arrives.",
	},
	{
		n: 2171,
		date: "2026-12-25",
		text: "3D games are lighter on phones: about a twelfth less work for every picture, with the same look. The people round the floor, the benches and the players' faces cost much less than they did.",
	},
	{
		n: 2170,
		date: "2026-12-25",
		text: "Michigan State plays in the Breslin Center in 3D: green chairs right round under white roof steel, the students on grey benches down on the floor, and the four bowed screens over center court at their real size. Pick your seat by its real section and row. Other schools with arenas that big can play in a plain copy of it.",
	},
	{
		n: 2169,
		date: "2026-12-25",
		text: "3D players move more smoothly. Their hands, elbows and knees jump from one spot to another in an instant about half as often as they take off, land, contest a shot, get round a screen, go up for a rebound or step into a pass.",
	},
	{
		n: 2168,
		date: "2026-12-24",
		text: "Draft alerts in online leagues: you're told when your pick is 3, 2 and 1 picks away, on your phone and in your team's post in the league's Discord, besides when you're on the clock. Pick your own on the Multiplayer page (10, 5, 3, 2 or 1 picks away), and add your Discord user ID there to be mentioned by name whenever it's your turn.",
	},
	{
		n: 2167,
		date: "2026-12-24",
		text: "In 3D arenas, the logo on the underside of the board over center court reads the right way round from the floor and the seats: on nineteen kinds of board it was backwards. The name under Miami's ball and the little logo screens over the ways in at Kansas are right side up too.",
	},
	{
		n: 2166,
		date: "2026-12-24",
		text: "In 3D games, teammates away from the ball screen for each other more often, much closer to how often NBA teams do it. The screener plants himself in the defender's way more often, and those screens now happen while the man with the ball runs his own play, instead of everybody waiting their turn.",
	},
	{
		n: 2165,
		date: "2026-12-24",
		text: "Another new 3D college arena: UCLA plays in Pauley Pavilion, built from photos of the real one: a bowl of eight sides round the floor, blue seats low and black ones over them, the yellow band and ribbon board all the way round, the tapered four-sided screens over center court, and a long screen low on the wall in each corner. With the Team Info file (press Apply Team Info again), UCLA plays in it in its own colors. Some of the other schools whose arenas hold about 12,500 to 15,000 play in a plain grey version, and you can watch from its real sections and rows.",
	},
	{
		n: 2164,
		date: "2026-12-24",
		text: "Your free agent board stays where it is when you reload the Free Agents page in an online league. It could look empty until you opened the page again, and ranking somebody then replaced it.",
	},
	{
		n: 2163,
		date: "2026-12-24",
		text: "North Carolina plays in the Dean Dome in 3D: the eight-sided blue bowl under its peaked roof, a 100-foot board over each corner instead of one over the court, and the students standing on the risers behind the basket. Pick your seat by its real section. Other schools with arenas that big can play in a plain copy of it.",
	},
	{
		n: 2162,
		date: "2026-12-24",
		text: "In 3D games, a big man is more often already on his way to set a screen as the ball comes over half court, about as often as in the NBA. Whoever throws the ball in now runs up the floor instead of jogging behind, and the ball handler slows as he crosses half court to look the defense over.",
	},
	{
		n: 2161,
		date: "2026-12-24",
		text: "3D players no longer all lurch at the same instant when a shot goes up or a rebound comes down. Each one carries on the way he was already moving and eases into boxing out, crashing the glass or getting back, about as hard as NBA players do. A trailing player is also no longer left too far behind to reach his own shot, and bounce passes no longer slow down after they hit the floor.",
	},
	{
		n: 2160,
		date: "2026-12-24",
		text: "Another small college gym in 3D: Merrimack's Hammel Court, ten rows of bleachers up either side under open steel beams, baskets hung from the ceiling with two more folded up over the seats, and an old bulb scoreboard on each end wall. Merrimack plays in it with its own colors and painted walls (with the custom Team Info file), and a plain version is home to other small colleges. And in every 3D arena, fans in the stands sit down on their seats: they hovered most of a foot over them.",
	},
	{
		n: 2159,
		date: "2026-12-24",
		text: "New 3D college arena: Lafayette plays in its real gym, the Kirby Sports Center, with the leopard and LEOPARDS painted on its long walls, the running track round the floor and its own four-sided scoreboard. The smallest schools play in a plain grey copy of it.",
	},
	{
		n: 2158,
		date: "2026-12-24",
		text: "College games in 3D have another new building: Indiana's Assembly Hall, two huge curved stands facing each other with a steep balcony over each, their concrete ends leaning together behind the baskets, a few rows of benches under them, and four big screens on bare trusses over center court at their real size and height. With the Team Info file (press Apply Team Info again), Indiana plays in it in crimson. Some of the other schools whose arenas hold about 15,000 to 18,000 play in a plain version of it. Watching from a seat, it has its real sections and rows (A to M, AA to MM and 1 to 10).",
	},
	{
		n: 2157,
		date: "2026-12-24",
		text: "3D players run more like NBA players: at speed their feet land nearly on one line and cross over it about as often as on film, quick players with their chest turned run it instead of shuffling sideways, and their hips no longer jump for an instant as they step.",
	},
	{
		n: 2156,
		date: "2026-12-24",
		text: "Free agency in online leagues with their own server. Rank free agents on your board, offer any of them up to 50% above his normal price, and say how many to sign at most. If others want him too, it's drawn: his mood toward you and your offer make your odds, and everybody sees the odds and the roll. Players cut during the season go the same way, before the next day's games. Only you see your board. Trade offers now end after 3 days, and commissioners can take a trade back without God Mode.",
	},
	{
		n: 2155,
		date: "2026-12-24",
		text: "Boston's and Charlotte's real rows are back after their arenas were resized, so a real ticket leads to the right seat when you pick one in a 3D game. Boston's upper loge (107 to 145), suites, lofts and rafters now have their real names, and so do Charlotte's sections 118 and 216 to 218 and its Founders Suites.",
	},
	{
		n: 2154,
		date: "2026-12-24",
		text: "Kansas plays its 3D home games in Allen Fieldhouse, built from photos of the real one: the steep bench stands on all four sides, the blue steel under the pitched roof, the scoreboard over the court, and BEWARE OF THE PHOG and PAY HEED on the walls. A plain version is home to other schools its size, and you can watch from its real sections and rows.",
	},
	{
		n: 2153,
		date: "2026-12-24",
		text: "3D arenas are true to size. The big boards over the court in Boston, Detroit and Washington, in arenas without a board of their own, and in college hang at the height and size of the real ones, Boston's decks and suites came down to where they really are, and Charlotte's stands are no longer a quarter too big.",
	},
	{
		n: 2152,
		date: "2026-12-24",
		text: "Draft night in online leagues with their own server. The lottery and the draft start at a set time (8 PM unless a commissioner or mod changes it), everybody watches the lottery drawn together, and each pick has a clock. Rank prospects on your own draft board and it picks for you if you can't be there. Commissioners and mods set it all in League Settings, Draft, and can pause, give more time, pick for a team or take back the last pick on the Draft page.",
	},
	{
		n: 2151,
		date: "2026-12-24",
		text: "Watching a 3D game from a seat: 16 college arenas now have their real sections where they are in life (Kentucky, Wisconsin, Purdue, LSU, Saint Louis, Duke, Baylor, New Mexico State, Illinois State, Richmond, Pacific, Eastern Washington, St. Bonaventure, George Washington, Loyola Marymount and Columbia), and Kentucky, Wisconsin, Purdue, LSU, Saint Louis, Duke, Baylor and George Washington their real rows too.",
	},
	{
		n: 2150,
		date: "2026-12-24",
		text: "Watching a 3D game from a seat: suites, lofts and boxes in 21 NBA arenas now have their real names (Suite 1150 in Dallas, Suite A12 in Los Angeles), so you can pick those too.",
	},
	{
		n: 2149,
		date: "2026-12-24",
		text: "Watching a 3D game from a seat: every NBA arena now has its real rows (AA, BB, A, B...), in the order they are in the building, and seat 1 is at the end it is in real life. Look at an old ticket, pick its section, row and seat, and watch from there.",
	},
	{
		n: 2148,
		date: "2026-12-24",
		text: "Watching a 3D game from a seat: no more black slab along the bottom from the top row in Boston, the dark back rows of every arena have light in them, and the people right in front of you have round heads instead of blocky ones on phones.",
	},
	{
		n: 2147,
		date: "2026-12-24",
		text: "Online leagues with their own server no longer get stuck on a missing GM. With auto play on, everything the league waits for has a time limit (24 hours unless a commissioner or mod changes it), then the game decides for whoever isn't there. Miss two in a row and you're Away: nobody waits for you until you're back. The server also sends phone notifications and Discord posts itself, and League Settings has how open teams are run.",
	},
	{
		n: 2146,
		date: "2026-12-24",
		text: "3D games no longer slow down for the last few seconds of a play on phones. While the next key play was being made ready, the players' steps in the one on screen were worked out all over again, every frame. Now both are kept.",
	},
	{
		n: 2145,
		date: "2026-12-24",
		text: "Fixed the Seat window opening empty on some phones. The camera in 3D games is now TV or any seat you pick; the other spots are gone.",
	},
	{
		n: 2144,
		date: "2026-12-24",
		text: "You can watch a 3D game from any seat in the arena, courtside to the last row. Tap the gear, Camera, Spot, then Seat, and pick your section, row and seat on the arena's own seating chart. All 30 NBA arenas have their real section numbers.",
	},
	{
		n: 2143,
		date: "2026-12-24",
		text: "Fixed 3D games going black and staying black when you skip ahead (to the last 2 minutes, for example) and press Play with Key Plays on.",
	},
	{
		n: 2142,
		date: "2026-12-24",
		text: "3D games stop less at cuts on phones. Wherever the picture goes next (the next key play, past a dead ball, into a replay and back) is now made ready before it cuts there. Players' names and numbers are painted before they come on, not as they do.",
	},
	{
		n: 2141,
		date: "2026-12-24",
		text: 'Online leagues that have their own server now have roles. Everyone joins with the same league link and their name, and only watches at first. The commissioner gives them a team (as GM or assistant GM) or a role (co-commissioner or mod), by the ID on their screen or with a password that works once. The Multiplayer page shows everyone who has which team and role. The commissioner link and "Your link" are gone: a password adds your other devices too.',
	},
	{
		n: 2140,
		date: "2026-12-24",
		text: "In 3D games, the end of a game that isn't close now looks like the NBA's. The player with the ball strolls over half court and slowly dribbles out the clock, nobody guards him, everybody else walks around, some shake hands or hug before the horn, and both benches stand up. Close games are played out as hard as before.",
	},
	{
		n: 2139,
		date: "2026-12-24",
		text: "Live 3D games are smoother on phones: the next play is made ready bit by bit before the picture cuts to it, instead of all at once as it does. And a live game no longer keeps old copies of itself in the phone's memory while the rest of it is being built.",
	},
	{
		n: 2138,
		date: "2026-12-24",
		text: "Headlines are rebuilt, on the Daily Schedule, the Dashboard and the News Feed. No more award race leaders off a game or two: a race is news once enough of the season backs it up, and the same goes for first place. There are new kinds: debuts, surprise starts, streaks, career milestones, and playoff series won. Small injuries and minor signings stay out, and quiet days show fewer headlines. College has headlines too: the Top 25, tournament winners and March upsets.",
	},
	{
		n: 2137,
		date: "2026-12-24",
		text: "Team History has one jersey control for each player: a Pre-retire jersey switch while they're still playing, and the Retire jersey button once they've retired. A number can't be fully retired before the player retires any more. Clicking a number on an active player's page pre-retires it too.",
	},
	{
		n: 2136,
		date: "2026-12-24",
		text: "If you have a server for multiplayer leagues, Tools > Multiplayer Server now shows every league on it, what it has cost this month, how much of Google's free part is used, and the limit. You can copy a league's link or delete a league there, and it links to your bill at Google.",
	},
	{
		n: 2135,
		date: "2026-12-24",
		text: "Your team's game in the scores bar at the top right looks the same whether or not it's being played live: it stays a game to come until it's over, then turns green or red. Live scores are in the Live Games row.",
	},
	{
		n: 2134,
		date: "2026-12-24",
		text: "In 3D games, players dribbling the ball up the floor no longer look like they're galloping. Their chest used to rock and their hips dip with every bounce. Now their body goes with their own steps, the way NBA ball handlers run.",
	},
	{
		n: 2133,
		date: "2026-12-24",
		text: "Fixed: with Steadier 3D (Test) on, a break or a black screen in a 3D game slowly filled up the phone's memory, which could make the page reload.",
	},
	{
		n: 2132,
		date: "2026-12-24",
		text: "A multiplayer league's server now stops itself before it could cost much. If it locks up, it restarts. If it has used too much, it stops for some hours, the league sees when it's back, and it carries on from where it was. Google has a limit of its own for it as well now. Already set yours up? Run the setup command again to turn this on.",
	},
	{
		n: 2131,
		date: "2026-12-24",
		text: "With Steadier 3D (Test) on, phones keep more finished frames ready, so short pauses while the phone clears its memory shouldn't be seen, above all in a game's first minute. Also fixed: a referee who was handed the ball and passed it straight on could break the 3D picture.",
	},
	{
		n: 2130,
		date: "2026-12-24",
		text: "Multiplayer leagues with their own server now save themselves every day and at the end of every season. A commissioner can rewind the league to any of those saves on the Multiplayer page. Everyone sees who did it, and it can be undone, so nobody can wipe out a season or a title for good. Each GM's device keeps a few saves of its own too, under Advanced.",
	},
	{
		n: 2129,
		date: "2026-12-24",
		text: "On phones, links work the way they do in regular BBGM: tap one and it gets a normal underline, not a faint one.",
		quiet: true,
	},
	{
		n: 2128,
		date: "2026-12-24",
		text: "The question marks on the multiplayer screens now walk you through everything step by step, with pictures of what you'll see: setting up a server, getting your friends in, playing on another device, making somebody a commissioner, and posting to Discord.",
	},
	{
		n: 2127,
		date: "2026-12-24",
		text: "A new multiplayer league's server no longer stops after 90 days. Google starts new accounts on a free trial, and setting up the server now includes the one button that ends it. Already set yours up? Run the setup command again and it takes you there.",
	},
	{
		n: 2126,
		date: "2026-12-24",
		text: "In multiplayer leagues with their own server, nobody can make moves for your team or change the league behind everybody's back any more. Every move goes to the server, which only does what that team's GM is allowed to do. Your team is yours: to run it on another device, open \"Your link\" from the Multiplayer page there, and keep that link to yourself. A trade with another GM is now an offer. They get a message, see it under Trade Proposals, and it goes through once they propose the same trade.",
	},
	{
		n: 2125,
		date: "2026-12-24",
		text: "Small touches to how players run in 3D games: drives, cuts and pull-ups start a bit earlier and are less often rushed, and a defender with time to spare leaves sooner to close out on a shooter.",
	},
	{
		n: 2124,
		date: "2026-12-24",
		text: "New multiplayer leagues are simmed by a server of their own, in the Google account of whoever starts them. The league goes on with everybody's game closed, and nobody's phone or computer is in charge of simming. This changes what we told you when multiplayer came out: it isn't free of a card any more. Google wants a credit card for a server, so whoever starts a league needs one, though a league normally stays within what Google gives for free. Friends who join still need nothing. If you set up your Google account for multiplayer before today, run the line on the New League page once more. Leagues that are online already stay as they are.",
	},
	{
		n: 2123,
		date: "2026-12-24",
		text: "Steadier 3D (Test) on phones goes after the steady little stutters: every frame is now drawn before it's due, so a slow one has time to finish instead of showing late. And when Key Plays jumps to another play, the picture waits for a full supply of frames before it fades in.",
	},
	{
		n: 2122,
		date: "2026-12-24",
		text: "Multiplayer is simpler to set up. Everything you need to start an online league is on the New League page now, joining one is a short form, and a league's Multiplayer page is just its link, its GMs and a few settings.",
	},
	{
		n: 2121,
		date: "2026-12-24",
		text: "Steadier 3D (Test) works as it should on iPhones: it was drawing the computer's version of a 3D game on the phone, about three times the picture, and fell far behind. Now it draws the phone's.",
	},
	{
		n: 2120,
		date: "2026-12-24",
		text: "Every player, coach and referee in a 3D game now has his own 3D head within seconds, and the flat drawn faces are gone from 3D games. Until now a phone kept drawn faces on everybody for most of the first minute of a new game. Games also start smoother on phones, and players' 3D heads come in much sooner on computers.",
	},
	{
		n: 2119,
		date: "2026-12-24",
		text: "In 3D games teammates crowd the player with the ball about half as often as before, much nearer to what NBA teams do. They come up the floor and set up the way real NBA fives do, are in their places when a throw-in, rebound or steal gets going, and the player with the ball waits for the screen that's coming to him.",
	},
	{
		n: 2118,
		date: "2026-12-24",
		text: "After a 3D game, players slapping hands and hugging really have hold of each other: their hands meet between them, however tall each one is, and an arm goes round the other man's back. Before, a hand went into a shorter man's face and an arm went right through his chest.",
	},
	{
		n: 2117,
		date: "2026-12-24",
		text: "Phones have a new test switch in Global Settings, under Games: Steadier 3D (Test). With it on, every frame of a 3D game is worked out a fifth of a second before it's shown, so a slow moment is over before you'd see it and the picture holds 60 frames a second better. It starts with the next game you open, and it's off unless you turn it on.",
	},
	{
		n: 2116,
		date: "2026-12-24",
		text: "In 3D games a loose ball, a pass or a rebound no longer goes through anybody's legs or body: it goes by them. A player's own two legs no longer pass through each other as they cross. And after the final horn the ball goes to the nearest referee, not to one still on his way over.",
	},
	{
		n: 2115,
		date: "2026-12-24",
		text: "3D players step like real NBA players. Running, their feet land close to one line under them and sometimes cross it, and their knees come through under them instead of swinging out to the side. No two steps take quite the same time, and a player whose body is turned off the way he's going limps along less.",
	},
	{
		n: 2114,
		date: "2026-12-24",
		text: "College games in 3D have another new building: Columbia's Levien Gymnasium, a white hall under a low ceiling, bleachers on both sides, two wide screens on one end wall, an old style scoreboard on the other, and baskets that hang from the ceiling. With the Team Info file (press Apply Team Info again), Columbia plays in it with its own lion, words and pictures of the city on the walls. About half of the other schools whose arenas hold fewer than about 4,000 play in a plain version of it.",
	},
	{
		n: 2113,
		date: "2026-12-24",
		text: "In 3D games nobody goes through the people and things around the floor: referees keep clear of the photographers, the players and each other, players go around the scorer's table and the basket stands, and nobody runs off into the seats after a rebound anymore. After a timeout, a referee is there to hand the ball in.",
	},
	{
		n: 2112,
		date: "2026-12-24",
		text: "3D games on phones freeze less when the camera cuts, when a pass is about to be caught, and as play slows back down after a dead stretch: the players, the officials and the ball are worked out a little at a time beforehand.",
	},
	{
		n: 2111,
		date: "2026-12-24",
		text: "On phones, the line under whatever you tap is back, and it's now under every link: player and team names with a face or logo beside them, game cards, scores and headlines too.",
	},
	{
		n: 2110,
		date: "2026-12-24",
		text: "Multiplayer leagues can post their news in your own Discord server. Make a forum channel there, copy its webhook, and paste it on the league's Multiplayer page. The game posts scores, trades, signings, injuries and draft picks, keeps the standings and the playoff bracket up to date, and makes a post for every team and player with news. Follow the ones you like, and Discord notifies you. Also, when two GMs play each other, both get the score notification now.",
	},
	{
		n: 2109,
		date: "2026-12-24",
		text: "3D games on phones hitch less when Key Plays or a live game cuts to the next play. More of that play is worked out before the cut.",
	},
	{
		n: 2108,
		date: "2026-12-24",
		text: "3D games on phones skip fewer frames: the game no longer stops the picture every few seconds to check how fast the phone's graphics chip is.",
	},
	{
		n: 2107,
		date: "2026-12-24",
		text: "Fixed a problem that kept part of some 3D games from being built, after a player who had been on the bench came back in.",
	},
	{
		n: 2106,
		date: "2026-12-24",
		text: "Trade offers sort by Your Δ and Other Δ in the right order again: ++++ comes above +++. Offers showing the same symbols are listed by team name, so the order doesn't give away which one is bigger.",
	},
	{
		n: 2105,
		date: "2026-12-24",
		text: "3D games: players' legs go around each other. A leg swinging past another player's no longer passes through it, and two players' shoes come down next to each other instead of in the same spot. A player holding the ball down low keeps it out in front of his leg, too, instead of inside it.",
	},
	{
		n: 2104,
		date: "2026-12-24",
		text: "The Nightly Recap story has a whole new look. It opens on the night's biggest game with every score under it, each game has its score, 3D highlights, story, quarters and box score on one page, and the night's top 10 players close it. Swipe either way to move through it, or tap a score to jump to that game.",
	},
	{
		n: 2103,
		date: "2026-12-24",
		text: "3D ball handlers have more room. Teammates come to the man with the ball one at a time and set up where NBA teams do, instead of crowding round him, and big men get off their screens quicker.",
	},
	{
		n: 2102,
		date: "2026-12-24",
		text: "On phones, 3D comes up sooner when you move to another live game, by a tap or by Auto switch. The next game keeps what was already built of it, and the building goes to the game you just opened first.",
	},
	{
		n: 2101,
		date: "2026-12-23",
		text: "The new hairstyles are gone, because they didn't look good. Hair is back to the original faces.js styles, and any player who had a new one now has the closest original. The new beards and the face sliders are still there.",
	},
	{
		n: 2100,
		date: "2026-12-24",
		text: "Links in a story (the box score button at the top, players' names) open right away. They used to load the whole game again, which could get stuck on the loading screen on a phone. And if loading the game ever does get held up there, the screen now says so, with a Reload button.",
	},
	{
		n: 2099,
		date: "2026-12-24",
		text: "3D players without the ball don't freeze at the three-point line anymore. When a team comes up the floor, the first players there used to run full speed to their spots, stop dead and wait for everybody else. Now they slow down on the way in and get there still moving, the way NBA players do.",
	},
	{
		n: 2098,
		date: "2026-12-24",
		text: "Multiplayer explains itself now. The Multiplayer page walks you through it in three steps: set up online storage, create a league, and invite your friends. It says why each step is there and tells you when it worked. Setting it up from a phone works, too: you type one short line instead of pasting a long one. If you already set it up on another device, you can connect this one with a link. The join page and each league's Multiplayer page tell you what to do next, and there's a new page about how it all works.",
	},
	{
		n: 2097,
		date: "2026-12-23",
		text: "College games in 3D have another new building: Loyola Marymount's Gersten Pavilion, a white gym with a red wall behind one basket and a blue one behind the other, offices looking out over the far stands, open steel under the roof and two big screens back to back over center court. With the Team Info file (press Apply Team Info again), Loyola Marymount plays in it in its own colors, lion and all. Other schools whose arenas hold fewer than about 4,000 play in a plain version of it.",
	},
	{
		n: 2096,
		date: "2026-12-24",
		text: "Online leagues: the All-Star teams, the dunk contest and the three-point contest are now picked once, by whoever is in charge of simming, so everybody in the league sees the same ones.",
	},
	{
		n: 2095,
		date: "2026-12-24",
		text: "3D games are shown more like a real broadcast. After a whistle, a timeout or the end of a quarter, the picture cuts to a close-up of the player it's about, at normal speed, then straight back to the game. The camera doesn't whip around or speed through stoppages any more, and the referee's bit at quarter breaks is gone.",
	},
	{
		n: 2094,
		date: "2026-12-24",
		text: "3D games: a hand on a player right next to him is laid flat with the fingers up, the way a defender keeps a hand on his man, instead of hanging off a sharply bent wrist.",
	},
	{
		n: 2093,
		date: "2026-12-23",
		text: "Daily Schedule: tap anywhere on a finished game's card, like its headline or recap, to open the game. Teams, faces, player names and Story still go to their own pages.",
	},
	{
		n: 2092,
		date: "2026-12-24",
		text: "Multiplayer is part of the game now. When you start a league, you choose single player or multiplayer. A new multiplayer league is kept in your own Google account: it's free, needs no card, and you set it up once by pasting one line. Then you send your friends a link. They open it, tap a team, and they're in, with no files or codes. You can also make a single player league multiplayer from its new Multiplayer page, which shows who runs each team and who's in the game. Leagues that are online already stay as they are.",
	},
	{
		n: 2091,
		date: "2026-12-24",
		text: "3D games: hands stay out of other players. A hand on somebody lies on his back, his side or his arm, fingers and all, instead of sinking into him, fingers stay out of a player's own legs, hips and head too, and two players' arms push each other aside instead of crossing through.",
	},
	{
		n: 2090,
		date: "2026-12-23",
		text: "3D fast breaks spread out. When a team wins the ball and runs, each player now takes his own lane up the floor, with teammates on both sides the way NBA teams run it, instead of bunching up in the middle. The player who grabbed the rebound gets out and runs too.",
	},
	{
		n: 2089,
		date: "2026-12-23",
		text: "3D players are solid to each other. A crouched player's head no longer sinks into the hip of the man next to him, and shoulders don't go through faces: two players who would run into each other lean out of each other's way. Hands stay in line with their arms too, so nobody's wrist looks broken.",
	},
	{
		n: 2088,
		date: "2026-12-23",
		text: "The new hairstyles look like real ones now. Long braids, locs, twists and cornrows were redrawn from photos of NBA players, with natural hairlines. Curls, the mullet and the rest were redrawn too, and most of them look better in 3D. So were the faded and patchy beards.",
		quiet: true,
	},
	{
		n: 2087,
		date: "2026-12-23",
		text: "Players in 3D games now play by the rules: no more taking the ball back over half court, stepping out of bounds with it, double dribbles, standing in the lane too long or throwing the ball in from on the court. When somebody does break a rule, it's in the play-by-play.",
	},
	{
		n: 2086,
		date: "2026-12-23",
		text: "The older 3D college arenas are cleaned up: Kentucky's, Wisconsin's, Purdue's, LSU's, New Mexico State's, Illinois State's, Saint Louis's and Duke's. The black steps, walls and patches in the stands are gone, the steps are the concrete color they are on TV, and the arenas load a little faster on phones.",
	},
	{
		n: 2085,
		date: "2026-12-23",
		text: "Opening a league while another one is open in a second tab works again. The second tab moves over to the league you just opened. Before, it could go back to its own league and push the new one out with an error.",
	},
	{
		n: 2084,
		date: "2026-12-23",
		text: "Sending a 3D log takes one tap now. Send log (Settings, under 3D Log, or below the frame rate on the 3D court) sends the whole log and copies a short code, so the code is all you paste. Only somebody with the code can open the log.",
	},
	{
		n: 2083,
		date: "2026-12-23",
		text: "Join room on the New League page takes an invite now too, the long code for a room on somebody's own Firebase project. Before, it only worked when pasted on the Multiplayer Sync page.",
	},
	{
		n: 2082,
		date: "2026-12-23",
		text: "Live games on phones, with Auto switch on: while you watch one game in 3D, your phone gets the likeliest next ones ready. When the picture goes to one of them, its 3D comes up in a few seconds instead of leaving you on the 2D court until the next switch.",
	},
	{
		n: 2081,
		date: "2026-12-23",
		text: "3D alley-oops look like real NBA ones. A player running in goes up off one foot with his legs split or trailing behind him, swings his arms up as he jumps, catches the lob on the way up, and brings it back behind his head or down by his ear before he throws it down. Before, everybody hopped straight up off two feet and tapped it in at the top.",
	},
	{
		n: 2080,
		date: "2026-12-23",
		text: "3D post-ups get their room. When a player backs his man down, his teammates know it's coming: one throws it in from the wing, the others clear his side of the floor and stay spread, and the help defenders stay home until he makes his move. Teammates used to stand in the paint right around him, and bring their defenders with them.",
	},
	{
		n: 2079,
		date: "2026-12-23",
		text: "3D players are solid to themselves. A player's hands and arms no longer go into his own face, head, chest or legs, in games or in cutscenes, and the ball he holds stays out of his face. Hands on hips rest on his hips, hands on his head rest on top of it, and his elbows go round his body.",
	},
	{
		n: 2078,
		date: "2026-12-23",
		text: "3D players holding the ball keep their balance. A player on his pivot foot used to lean way over to one side with nothing under him and never fall. Now his weight has to be held up by where his feet are as he pivots, jabs and pump fakes, and his free foot comes down a real stance away from his pivot foot.",
	},
	{
		n: 2077,
		date: "2026-12-23",
		text: "3D defenders get back calmly. They read where their man and the ball are headed and ease into their spots like NBA players, instead of running past them, stopping dead and coming back out.",
	},
	{
		n: 2076,
		date: "2026-12-23",
		text: "Live 3D games on phones: a game you join on today's page comes up in 3D as soon as the part being played is ready, instead of waiting for the whole rest of the game. And it plays smoother: the scores, stories and recaps on the page aren't redrawn several times a second behind the picture any more.",
	},
	{
		n: 2075,
		date: "2026-12-23",
		text: "Sportsbook: open a live game and it plays in 3D right there, above your bet slip, while its lines move. On a phone, tap Watch live and it stays at the top as you scroll through the props.",
	},
	{
		n: 2074,
		date: "2026-12-23",
		text: "Online leagues: a player can't end up in two moves at once any more. If two of you sign the same free agent, or trade for the same player, in the same moment, the first one gets him. The other move is undone completely, never half of it, and that GM is told who has him now.",
	},
	{
		n: 2073,
		date: "2026-12-23",
		text: "3D dunks look like real dunks. A man running in goes up off one foot with his other knee driven high, keeps the ball at his chest until he is in the air, and brings it over his head only at the end. He throws it straight down through the rim, then his arms come down and he lands on the move. No more hanging in the air with the ball held up, stopping dead before an alley-oop, or the ball jumping from his hand to the rim.",
	},
	{
		n: 2072,
		date: "2026-12-23",
		text: "College Daily Schedule: the games come first, with the standings under them. Your school's game can be watched or simmed until the day ends at midnight, even after the last NBA game of the night has tipped off. Every game to come has a headline.",
	},
	{
		n: 2071,
		date: "2026-12-23",
		text: "Many more ways to make players look: 12 new beards and mustaches, and new sliders for the jaw, chin, hairline, hair volume, beard length, eyes, eyebrows, nose and lips, plus beard and eyebrow colors of their own. They're all in the face editor and all in 3D games. New players get them about as often as real players wear them; nobody already in your league changes.",
	},
	{
		n: 2070,
		date: "2026-12-23",
		text: "3D players' shoulders sit lower. With their arms down, their traps used to ride up toward their ears and hide their necks. Now they come out about where real NBA players' do, and still rise when a player raises his arms. Jerseys were refitted to match.",
	},
	{
		n: 2069,
		date: "2026-12-23",
		text: "College schedules: schools no longer play a conference opponent three times. Conferences that changed size play the number of games real ones do (the new Pac-12: 16, everybody once at home and once away), home and away games come out even, and rematches are at least about two weeks apart. Starts with the next season's schedule.",
	},
	{
		n: 2068,
		date: "2026-12-23",
		text: "Online leagues: when two of you do something at the same moment, everybody's league comes out the same. Two moves at once each keep their own line in the news, a signing's new roster order reaches everyone, and two playoff games played at once both count on the bracket.",
	},
	{
		n: 2067,
		date: "2026-12-23",
		text: "3D games: when players on the bench stand up, at the end of a game or any other time, they stand in front of their chairs, not inside them. A man coming off the floor turns around and backs up to his chair before he sits.",
	},
	{
		n: 2066,
		date: "2026-12-23",
		text: "Fixes from the original BBGM: PER and BPM come out right when players change teams during the season. A player finishing his rookie deal now asks your team for more if he's unhappy, as everybody else does. Saved leagues on iPhones ask Safari not to clear them when a new season starts. Late putback tries show up in the play-by-play, salaries line up in their columns, and Ctrl+K or Cmd+K works while you're typing.",
	},
	{
		n: 2065,
		date: "2026-12-23",
		text: "3D games get to the arena much sooner. The skyline at the start is one short look with no graphics over it, then the title and the teams. The matchup goes up once you are inside, and the first story graphic over the warm-ups.",
	},
	{
		n: 2064,
		date: "2026-12-23",
		text: "A computer left simming the league for days shouldn't run out of memory and crash any more. Every night CPU teams weighed trades, the game held on to hundreds of thousands of player outlooks nobody needed again. Now it keeps only the ones still in use.",
	},
	{
		n: 2063,
		date: "2026-12-23",
		text: "Shared leagues: players' 3D heads for the next games are made ahead of time again when you open the league. Loading them could be turned away while the league was still connecting, so a game watched right after it was simmed could start with flat faces, on phones above all.",
	},
	{
		n: 2062,
		date: "2026-12-23",
		text: "Show more on a game's recap now opens just the rest of the story, with no players or clips in the middle of it. The 3D clips of the game's best plays moved down to Plays, under Top plays.",
	},
	{
		n: 2061,
		date: "2026-12-23",
		text: "3D games: defenders get back on fast breaks. They keep running in with the ball instead of pulling up at the three point line, so there is somebody at the rim about as often as in the NBA, and the five of them are less bunched up.",
	},
	{
		n: 2060,
		date: "2026-12-23",
		text: "The gear editor in Customize Player has a Random button. Each press puts together gear the player could really be wearing: what players wear that season, about as often as they really wear it, in his team's colors, with shoes from his own brand if he has one. Shoes and gear are also down to name brands now, like Nike, Jordan and adidas. To clear out the little-known ones, press Apply Real Gear in League Settings again.",
	},
	{
		n: 2059,
		date: "2026-12-23",
		text: "Real gear for the whole league: there are now more than 250 real shoes to pick from, and nearly every current NBA player wears his own. Everybody else, random players included, has a shoe deal with one brand and wears its shoes of that season. Press Apply Real Gear in League Settings to put it on every player in your league now. In Customize Player you can pick any shoe in any colors, and a brand for headbands, sleeves, wristbands, pads, tights and socks.",
	},
	{
		n: 2058,
		date: "2026-12-23",
		text: "The Standings page has a slider for the date (Dominic's idea). Slide it back to see every team's record, the order and the rest of the table as of any night of the season, from opening night on. It works for past seasons and college too, and it stays on the same date when you switch seasons, so you can compare this January 7 with last year's.",
	},
	{
		n: 2057,
		date: "2026-12-23",
		text: "3D arenas: black patches are gone from eight buildings: San Antonio, Toronto, Milwaukee, Oklahoma City, Houston, Minnesota, Indiana and Atlanta. Striped suite floors, black corners and dark ways in are lit the way they should be, and none of them is any heavier to draw on a phone.",
	},
	{
		n: 2056,
		date: "2026-12-23",
		text: "The rest of the NBA's 3D uniforms, all the way back to 1946-47, have been cleaned up too, home and away. Team names, numbers and logos are their real shape instead of stretched and running under the arms, letters that were cut off are whole, stripes, pinstripes and belts run unbroken, half logos on the shorts are whole, and names and numbers are easier to read.",
	},
	{
		n: 2055,
		date: "2026-12-23",
		text: "3D players look a lot more like their own faces. Haircuts, fades, beards, jaws, noses, eyes and smiles follow each player's drawing much more closely: buzz cuts and fades are a real shade instead of solid black, thin goatees and mustaches are light, and hair is as tall and as wide as it's drawn.",
	},
	{
		n: 2054,
		date: "2026-12-23",
		text: "3D games: fast breaks are fast. After a rebound or a steal the ball gets up the floor about as quickly as in the NBA, the man who won it brings it up himself as often as NBA players do, and the others spread out and run up their own sides instead of in a bunch up the middle.",
	},
	{
		n: 2053,
		date: "2026-12-23",
		text: "With the Team Info file (press Apply Team Info again), 3D players wear real gear: 88 real shoes, each player's own signature shoes where he has them and what the league really wore that season for everybody else, back to 1947. Headbands, sleeves, wristbands, tights and socks have the real marks on them from the seasons that had them.",
	},
	{
		n: 2052,
		date: "2026-12-23",
		text: "College games in 3D have another new building: George Washington's Smith Center, four stands in a white hall under a low ribbed ceiling, with rows stacked over both baskets and four screens in a black hood over center court. With the Team Info file (press Apply Team Info again), George Washington plays in it in navy and gold. Other schools whose arenas hold fewer than about 5,500 play in a plain version of it or of St. Bonaventure's.",
	},
	{
		n: 2051,
		date: "2026-12-23",
		text: "3D players show real emotion on their faces: smiles, laughs, shouts, winces, nerves and tears, each measured on real NBA players' faces. A feeling builds and fades instead of switching on and off, and no two players take it quite the same way. You'll see it on draft night, at the podium, in the locker room, and in games after big shots, dunks, misses and fouls.",
	},
	{
		n: 2050,
		date: "2026-12-23",
		text: "College games in 3D have another new building: St. Bonaventure's Reilly Center, a small, low gym with red seats down both sides, blue bleachers pulled out to the floor, open steel overhead and two big screens leaning back to back over center court. With the Team Info file (press Apply Team Info again), St. Bonaventure plays in it in its own colors. Other schools whose arenas hold fewer than about 5,500 play in a plain version of it.",
	},
	{
		n: 2049,
		date: "2026-12-23",
		text: "3D games: players turn round like real ones. Coming out of a screen, a box-out or a pass, a man used to whip his whole body round in a third of a second; now he comes round a step at a time, as NBA players do on film, and he is already square as he gets to a screen.",
	},
	{
		n: 2048,
		date: "2026-12-23",
		text: "3D games: after a basket, the player taking the ball out is relaxed about it now. He walks or jogs straight out with the ball at his waist or chest, turns around as he steps over the baseline and throws it in, instead of holding it up over his head. How fast he goes and how high he carries it come from 1,154 real NBA inbounds.",
	},
	{
		n: 2047,
		date: "2026-12-23",
		text: "3D games: pick and rolls move more like the NBA's. Ball handlers come into a screen quicker, a player coming for a handoff runs to it at full speed instead of drifting over, and a shooter hurrying to his spot no longer slides there faster than anyone can run.",
	},
	{
		n: 2046,
		date: "2026-12-23",
		text: "Coaching a college is a full career now. The coaching carousel shows every open job with how interested it is in you: take the sure offer, or apply for up to three bigger ones and hope. Some of your players and recruits can follow you to the new school. Your dashboard shows what the athletic director wants this season and how safe your job is. Recruiting and the transfer portal keep your whole list in one table with where you stand, your odds, your offer and your priority, beside next season's roster. Coach History lists your recruiting classes and who you sent to the draft.",
	},
	{
		n: 2045,
		date: "2026-12-23",
		text: "Free throws in 3D games: the referees are in their places before the shooter gets the ball, and stand still while he shoots. They no longer walk across the floor right behind him.",
	},
	{
		n: 2044,
		date: "2026-12-23",
		text: "3D games run steadier: far fewer short stops of the picture in the middle of a play. It looks the same as before.",
	},
	{
		n: 2043,
		date: "2026-12-23",
		text: "3D games open more like a real broadcast: two announcers talk with microphones on the floor while the teams warm up, and each team's star gets a close-up, then a full-screen card with his numbers and where they rank in the league, with team-colored wipes in between.",
	},
	{
		n: 2042,
		date: "2026-12-23",
		text: "College: a new 3D arena, built like Eastern Washington's Reese Court, with two decks on each side, balconies and scoreboards on the end walls, and a ceiling that drops over the stands. Eastern Washington plays there in its own colors, and other small schools get a gray one. In every arena, scoreboards on the end walls now stay in the picture from high cameras.",
	},
	{
		n: 2041,
		date: "2026-12-23",
		text: "Several live 3D games at once on a computer look sharper: the small pictures are drawn with up to four times the detail, so faces, jerseys and numbers are clear instead of speckled.",
	},
	{
		n: 2040,
		date: "2026-12-23",
		text: "3D players' gear looks like what NBA players really wear: arm sleeves that stop at the middle of the biceps, terrycloth wristbands, padded knee sleeves, hinged braces, ribbed socks, snug undershirts, knit shoes, and real headbands, goggles and face masks in place of ones drawn on. A face mask and goggles can be picked for a player under Gear, and players who wear glasses play in goggles.",
	},
	{
		n: 2039,
		date: "2026-12-23",
		text: "3D games: players moving slowly step like real ones. A longer step takes longer, as NBA players' do on film, where a foot used to be snatched into place, walking, turning on the spot or pulling up.",
	},
	{
		n: 2038,
		date: "2026-12-23",
		text: "Every NBA team's current home and away uniform in 3D games is redrawn to match the real one: side stripes, waistbands, hems, collars, team names, the real shape and place of the numbers front and back, and the league's logo at the back of the neck. Phoenix's sunburst and Washington's bands are the ones they really wear.",
	},
	{
		n: 2037,
		date: "2026-12-23",
		text: "The menus along the top (NBA, Team, Players and the rest) now go away as soon as the window is too narrow for them, instead of squeezing out the date and the season. They're all in the side menu.",
	},
	{
		n: 2036,
		date: "2026-12-23",
		text: "Watching several live 3D games at once on a computer: each game now runs on its own, so they no longer hold each other up and stutter together. If your computer can't keep every game at 60 frames a second, a game settles at an even 30 until it can. This is for Chrome and Edge on a computer; phones are as they were.",
	},
	{
		n: 2035,
		date: "2026-12-23",
		text: "Point at a team, a player or a game card and it now comes slightly off the screen toward you: a touch bigger where it is, with a soft shadow under it. It no longer slides up the page.",
	},
	{
		n: 2034,
		date: "2026-12-23",
		text: "Today's Daily Schedule keeps to its own level's live games: with college on, only college games play at the top and are in the list, and on the pro side only pro games.",
	},
	{
		n: 2033,
		date: "2026-12-23",
		text: "3D faces: new expressions (taken back out).",
		quiet: true,
	},
	{
		n: 2032,
		date: "2026-12-23",
		text: "3D games: when a player goes from one way of moving into another, a slide into a backpedal or a contest into a run, his feet step over at a real pace. A foot used to flick across in a blink about twenty times a game.",
	},
	{
		n: 2031,
		date: "2026-12-23",
		text: "Headlines on the Dashboard and in the News Feed take up less room: each one is only as tall as its words, so an injury is half the height it was, and nothing is cut off with dots any more.",
	},
	{
		n: 2030,
		date: "2026-12-23",
		text: "In the second half of 3D games, players with the ball no longer turn their back to the play and stand there dribbling at the wrong basket.",
	},
	{
		n: 2029,
		date: "2026-12-23",
		text: "A team's logo and its name are now one button that lifts together when you point at it, instead of a line under the name, and so are a player's face and name. That goes for the top of every game's page, standings, schedules, playoffs, rosters and everywhere else on the site.",
	},
	{
		n: 2028,
		date: "2026-12-23",
		text: "3D faces: players have real jaws and chins. They no longer cave in from the cheeks to a tiny chin: every head's jaw is as wide as real NBA players' are, and each player still has his own, from narrow to square.",
	},
	{
		n: 2027,
		date: "2026-12-23",
		text: "College games in 3D have another new building: Richmond's Robins Center, a dark bowl with a wood-fronted terrace and a big screen in each corner, a low ceiling with two lines of lights and the round board over center court. With the Team Info file (press Apply Team Info again), Richmond plays in it in navy. Other schools whose arenas hold about 7,000 to 8,500 play in a plain version of it or of Baylor's. And in any arena with a low ceiling, a raised camera no longer goes black.",
	},
	{
		n: 2026,
		date: "2026-12-23",
		text: "3D games: players dribble with their whole body now. Shoulders, arms, back and ball all move together the way real NBA ball handlers do, instead of stiff arms jerking on their own. They get down over the ball, pound it off the hip with a long loose arm, and the free hand hangs relaxed.",
	},
	{
		n: 2025,
		date: "2026-12-23",
		text: "3D game sound: the crowd reacts like a real NBA crowd. It rises while a big shot is in the air, stays loud after a home basket, longest late in a close game, and goes quiet when the road team hits a big one. There are new real recordings of groans, boos, gasps and roars, and a miss or a free throw gets its reaction right away instead of up to a second late.",
	},
	{
		n: 2024,
		date: "2026-12-23",
		text: "College games in 3D have another new building: Pacific's real arena in Stockton, with its star of timber beams overhead, wood bleachers on one side, seats on top of a padded wall behind each basket, and screens over the corner doors. With the Team Info file (press Apply Team Info again), Pacific plays in it in orange and black. Other schools whose arenas hold fewer than 7,000 play in a plain version of it.",
	},
	{
		n: 2023,
		date: "2026-12-23",
		text: "3D games: jersey collars have their real shape. Round collars are round again instead of sagging to a point, V-necks come to a clean point, and the trim follows them in one smooth line, on every team and in every season.",
	},
	{
		n: 2022,
		date: "2026-12-23",
		text: "3D faces: no more coal smeared across players' faces. Stubble now grows where a real beard does, all the way round the jaw and up to the ears, in the player's own hair color, and shaved heads get the same treatment.",
	},
	{
		n: 2021,
		date: "2026-12-23",
		text: "College games in 3D have a new building: Baylor's real arena, with its peaked screens at both ends, the open steel roof and the gold seats beside the benches. With the Team Info file (press Apply Team Info again), Baylor plays in it in green and gold. Other schools whose arenas hold about 7,000 to 8,500 play in a plain version of it.",
	},
	{
		n: 2020,
		date: "2026-12-23",
		text: "3D games: the trim inside a wide jersey collar is one thin line again, not a thick wedge, and players far from the camera no longer have a gray mark under the back of the collar.",
	},
	{
		n: 2019,
		date: "2026-12-23",
		text: "3D games: big men play with their back to the basket now. A man posts up, seals his defender for the pass, backs him down with real bumps a dribble at a time while the defender leans back into him, then goes to a hook, a drop step, a spin, a shoulder fake, an up and under or a turnaround jumper, or passes back out. Size, strength, inside scoring and where the help is decide who does it and which move, about as often as in today's NBA.",
	},
	{
		n: 2018,
		date: "2026-12-23",
		text: "3D games run a little lighter, on phones above all: less for your device to work out in every frame, with the same picture. Players on the bench, coaches and photographers move more smoothly too.",
	},
	{
		n: 2017,
		date: "2026-12-23",
		text: "3D games: shots after a dribble or two come in at real NBA speed. Shooters catch the pass farther from where they'll shoot and keep moving through the catch, so they pull up off a real drive instead of getting to their spot early and waiting on it.",
	},
	{
		n: 2016,
		date: "2026-12-23",
		text: "3D games: players run with their whole body. Their hips tip with every step, the chest stays over the foot they are on, and the shoulders answer the hips, the way real players run. Before, the hips stayed dead level and the chest rocked from side to side.",
	},
	{
		n: 2015,
		date: "2026-12-23",
		text: "3D players wearing an arm sleeve no longer have patches of the sleeve's color on the back of their neck, and no skin shows between the sleeve and the jersey.",
	},
	{
		n: 2014,
		date: "2026-12-23",
		text: "The Warriors' jerseys look like the real ones from behind: blue names and numbers on the white one, gold on the blue one, in their own lettering, with the league logo at the back of the neck. And in 3D, every team's collar sits properly at the back of the neck instead of dipping in a deep V, with names and numbers higher up and out of the shorts.",
	},
	{
		n: 2013,
		date: "2026-12-23",
		text: "3D games: bench players no longer walk straight through each other as they pass in front of the bench at a timeout. They go by on their own side.",
	},
	{
		n: 2012,
		date: "2026-12-23",
		text: "3D games: when two players are up against each other, their legs go through each other much less. A player puts his foot down where there is room beside the other man's leg and swings his own leg round it, the way real players do.",
	},
	{
		n: 2011,
		date: "2026-12-23",
		text: "Trade summaries: the trade tree is much cleaner. Each team starts with who and what it still has from the trade, then one short line for each player and pick with where he ended up and his win shares. Players who signed again with the same team no longer show as having left.",
	},
	{
		n: 2010,
		date: "2026-12-23",
		text: "Hovering looks better everywhere: game cards, news stories and team names rise or light up under your mouse, instead of underlining every line. Plain links like player names still underline, with a thinner line that fades in.",
	},
	{
		n: 2009,
		date: "2026-12-23",
		text: "3D games: the black curtain behind the scorer's table is gone in every arena. The crowd comes right down behind the table, the way it does on TV, and each arena shows its own rows, aisles and tunnels there.",
	},
	{
		n: 2008,
		date: "2026-12-23",
		text: "Live scores at the top always sit in their own row under the main bar now, even when only one or two games are on. They no longer squeeze in beside the date and get cut off.",
	},
	{
		n: 2007,
		date: "2026-12-23",
		text: "3D games: a player's whole body carries on from one move into the next. His hips no longer pop up or drop for a split second as he goes from a pass into a run, a run into a contest, or up off the floor for a jump.",
	},
	{
		n: 2006,
		date: "2026-12-23",
		text: "3D cutscenes: players wear your team's own custom uniforms in the locker room now, home and road, instead of a plain version. The jerseys hanging in the stalls match too, and so do the shorts under their warm-up shirts, in games as well. Past seasons show the uniforms the team wore then.",
	},
	{
		n: 2005,
		date: "2026-12-23",
		text: "Trade summaries: win shares after a trade count only what a player did as a pro. His college seasons were being added in, and what he did for his new team showed as 0. The same mix-up is fixed in redrafts, trivia, trading cards, game recaps, and the lists by college, country, jersey number and draft pick.",
	},
	{
		n: 2004,
		date: "2026-12-23",
		text: "3D games: the sound is rebuilt so it's a full NBA arena, not a small gym. A big crowd all around you carries it, with the ball, the shoes and the shouts inside it instead of on top, and the arena's music plays during play with new beats and a real drum line.",
	},
	{
		n: 2003,
		date: "2026-12-23",
		text: "3D games: each arena's floor and the people around it are lit the way that arena looks on TV. Golden State's front row sits in bright light and Chicago's in the dark, Boston's and Portland's floors are lighter, and Washington's and Miami's are darker.",
	},
	{
		n: 2002,
		date: "2026-12-23",
		text: "3D games: players' heads turn at a real person's speed when they look back over a shoulder at the ball. They used to whip from one side to the other in a blink.",
	},
	{
		n: 2001,
		date: "2026-12-23",
		text: "3D games: Sacramento plays in its own arena now, built from photos and views from its seats. Black seats all round, the glass front of the building behind the left basket, suites and open lofts under two lit rings, the long scoreboard with its sides bent in, screens leaning toward the floor and the arena's name standing on top, two more boards over the corners, and lit boards over the ways in. With the real Team Info file the sign is the arena's real one, and that part gets there with Apply Team Info in League Settings.",
	},
	{
		n: 2000,
		date: "2026-12-23",
		text: "3D games: players no longer skip across the floor. Now and then a defender would jump as much as 45 feet to the bench as a timeout started, or a sub would jump 10 feet running on. Everybody runs there now, and nobody runs faster than a real player can.",
	},
	{
		n: 1999,
		date: "2026-12-23",
		text: "Fixed: in 3D games the ball disappeared while a player held it, like when he went up for a shot. It stays in his hands the whole way now, on phones and computers.",
	},
	{
		n: 1998,
		date: "2026-12-23",
		text: "3D games: Portland plays in its real arena now, built from the team's own seat views and this season's photos: red and black seats, the row of suites right round, the pink lights in the ways in, the long pale panels under the roof, and the new scoreboard with its bowed screens, the ring under it, a big screen over each corner and a long one across each end. With the real Team Info file the building has its real name and sign.",
	},
	{
		n: 1997,
		date: "2026-12-23",
		text: "3D games: jump shooters keep moving around their shots like NBA players. They step into the catch or drift off their man instead of getting to their spot early and standing on it, square up to the rim as the ball gets to them, and carry a little of that movement through the jump and the landing.",
	},
	{
		n: 1996,
		date: "2026-12-23",
		text: "The money icon on a game now opens the Sportsbook in a big pop-up, right on the page you're on: that game's lines, every prop, same game parlays and your bet slip, before the game and while it's live. Also fixed: Done and Clear on the bet slip now really clear it after a bet.",
	},
	{
		n: 1995,
		date: "2026-12-23",
		text: "Headlines only has recent news now. A preseason trade or signing could sit at the top for months, as if it had just happened. Every headline now counts for less each day and is gone after three, so a quiet stretch shows fewer of them instead of old ones.",
	},
	{
		n: 1994,
		date: "2026-12-23",
		text: "3D games: the Clippers play in their own arena in Inglewood now, the real building level by level: black seats all the way around, the Wall climbing straight up behind one basket with no suites in it, a warm row of suites and one long ribbon board around the rest, and the giant halo scoreboard ringing the whole floor with screens on its outside and inside. Seasons before 2025 stay in the building they shared with the Lakers. The new sign comes with Apply Team Info.",
	},
	{
		n: 1993,
		date: "2026-12-23",
		text: "3D games: a player who catches a pass up over his head brings the ball down before he puts it on the floor. It used to be flung down out of the air.",
	},
	{
		n: 1992,
		date: "2026-12-23",
		text: "3D games: players hold the ball without dribbling about twice as often as before, like NBA players do. They catch it, face up, swing the ball from hip to hip, bring it up over their heads to look for a teammate, then go hard when they put it on the floor. The ball moves in their hands the way it did in real NBA players' hands, instead of sitting on one hip.",
	},
	{
		n: 1991,
		date: "2026-12-23",
		text: "3D games on iPhones: the sound is built to come back after a call, a locked screen or another app, and if it doesn't, tapping the screen restarts it. Whistles and baskets from before you turned the sound on no longer all go off at once. Sound stays with the picture on Bluetooth earbuds, and leaving a game lets your own music play again.",
	},
	{
		n: 1990,
		date: "2026-12-23",
		text: "3D games: players battle longer inside. A defender near the basket moves with his man now, step for step, instead of a beat behind him, and when a shot goes up he gets into his man and stays on him for the rebound.",
	},
	{
		n: 1989,
		date: "2026-12-23",
		text: "3D games: a player turning around could come out a hair different on an iPhone than on a computer, enough for the two to drift into showing different plays. Everybody sees the same game again.",
	},
	{
		n: 1988,
		date: "2026-12-23",
		text: "3D games: passes that get a crowd going. Players now throw it behind their back, wrap it around the man in front of them near the basket, drop it off in mid-air, whip it across the court with one hand, look one way and pass the other, and touch it straight on to the next man. The better the passer, the more you'll see, and only when the pass is there.",
	},
	{
		n: 1987,
		date: "2026-12-23",
		text: "3D games: every arena's stands are lit the way that building is on TV now. Brooklyn's crowd sits in the dark behind a bright floor, Denver's is bright all the way up, and in most buildings the light fades the higher you look. Games also ask less of a phone's graphics chip on every frame.",
	},
	{
		n: 1986,
		date: "2026-12-23",
		text: "3D games: players looking around during a stoppage no longer whip their heads around in an instant, and a player knocked off his feet no longer spins halfway around in one frame. Overhead passes are stepped into instead of both feet sliding. When a player gets hurt, his teammates and the trainer go to where he is.",
	},
	{
		n: 1985,
		date: "2026-12-23",
		text: "3D games: defenders slide and backpedal like NBA players now. Each slide is a push and a hop: the body drops onto the lead foot, goes up and across as the other foot catches up, and no two are quite alike. One foot stays a little ahead of the other instead of both on one line, the feet no longer nearly touch, and the hands keep working. Before, they glided sideways at one height with their hands still.",
	},
	{
		n: 1984,
		date: "2026-12-23",
		text: "3D games: players carry themselves like NBA players at every speed. A man getting somewhere without hurrying walks tall now, with long steps from heel to toe, where before he jogged along bent over with his knees bent. The faster he runs, the further he leans into it.",
	},
	{
		n: 1983,
		date: "2026-12-23",
		text: "3D games: defenders get back on fast breaks like an NBA team. After a rebound or a steal they spread out across the floor, each with his own man, instead of running back in a bunch, and the last man back gets to the rim in time to help.",
	},
	{
		n: 1982,
		date: "2026-12-23",
		text: "3D games: you can hear the new moments now, not just see them. Teammates slap hands at the free throw line and along the bench, chairs clack as they are carried out for a timeout and back, the team shouts as the huddle breaks, and a man hitting the floor or landing in the front row gets a gasp and brings his bench up. A player letting out a yell or arguing with a referee has a voice. When the home team wins it all, the crowd stays up through the trophy; when the visitors do, the arena goes quiet but for them and their fans, instead of chanting for defense.",
	},
	{
		n: 1981,
		date: "2026-12-23",
		text: "3D games: teammates go in at the rim behind a drive more often, and all the way. A man who sets off for the basket as a teammate drives now runs a real NBA player's whole cut, and a big man who has set a screen rolls, pops or slips off it the way NBA big men do, in one smooth run.",
	},
	{
		n: 1980,
		date: "2026-12-23",
		text: "3D games: the ball never hangs in the air between plays any more. At free throws, whistles, throw-ins, breaks, the opening tip and the final buzzer the ball is in somebody's hands, bouncing or rolling, and the referee turns to whoever is throwing it to him and catches it.",
	},
	{
		n: 1979,
		date: "2026-12-23",
		text: "3D games: when play stops, a clip or a game you join late now shows every player doing exactly what everyone else saw him do. Players with low endurance are bent over their knees catching their breath sooner again.",
	},
	{
		n: 1978,
		date: "2026-12-23",
		text: "3D games: defenders who start close to a jump shooter come out at him like NBA defenders too. They keep their speed all the way to the shot and run on past him more often, instead of pulling up in front of him. And while the pass is still on its way to an open shooter, the man guarding him no longer heads back early.",
	},
	{
		n: 1977,
		date: "2026-12-23",
		text: "3D games: Utah plays in its own arena now, the real building the way it looks this season: steep black stands right down to the floor on all four sides, four terraces with glowing edges stacked over one end, lounges hung high over both sides, warm suites between two ribbon boards, and the new eight-sided scoreboard with the arena's name under it and a long screen over each corner of the stands. With the real Team Info file the building has its real name and sign.",
	},
	{
		n: 1976,
		date: "2026-12-23",
		text: "3D games run lighter on phones. The page now does about a fifth less work on every frame, so there is more room before it stutters, and players move a touch smoother between frames. Something that could make Safari stop and wait in the middle of every frame is gone too.",
	},
	{
		n: 1975,
		date: "2026-12-23",
		text: "3D games: players' hands and elbows move smoothly from one thing into the next now. Arms used to jump to a new spot in an instant, going up for a catch, letting go of the ball or squeezing past somebody. They carry on from where they were going, and a caught ball is brought down instead of blinking from over his head to his chest.",
	},
	{
		n: 1974,
		date: "2026-12-23",
		text: "3D games: the sound was checked against 13 real NBA broadcasts, and it is wider now. The crowd and the floor spread out left to right the way they do on TV, where before most of it came from one spot in the middle. The arena plays something under most possessions, with seven new beats, and starts it up again after an offensive rebound. There is a low rumble of a full building under everything, and the floor no longer drops away so far at a whistle.",
	},
	{
		n: 1973,
		date: "2026-12-23",
		text: "3D games: a player knocked to the floor stays where he fell instead of sliding back along it, players lined up for a free throw don't wander off across the lane while the shooter has the ball, and a player who stops for a split second or picks up a loose ball no longer snaps upright before he runs off.",
	},
	{
		n: 1972,
		date: "2026-12-23",
		text: "3D games: players near the basket are physical with each other, like in the NBA. A man next to an opponent puts a hand or forearm on him and keeps it there as they move, and two men leaning into each other for position really lean. Before, they mostly stood side by side with their arms down.",
	},
	{
		n: 1971,
		date: "2026-12-23",
		text: "3D games: fouls on a shot are real hits now. The defender gets to the spot, sets himself and takes it in the chest, and a hard one puts him flat on his back, feet up and sliding, till a teammate pulls him up. The shooter gets the shot off through it and is knocked off his line, sometimes onto a hand or down on the floor, and the whistle on an and-one goes as the contact happens. Men also step round anybody down on the floor now, not over his legs. At free throws, nobody rushes to his spot at a sprint or drifts off it before the shot.",
	},
	{
		n: 1970,
		date: "2026-12-23",
		text: "3D games: the benches come alive at timeouts and subs. When a timeout is called the bench gets up, carries the chairs out onto the floor, and goes out to slap hands with the five coming in. In the huddle they stand round with a hand on a teammate's shoulder, clap as it breaks up, and carry the chairs back. A player going in after a timeout comes straight out of the huddle, and a player coming off slaps hands down the bench on the way to his seat.",
	},
	{
		n: 1969,
		date: "2026-12-23",
		text: "3D games: players no longer stand like statues when play stops. At free throws and after whistles they shift their weight, look round, wipe their hands, tug at their shorts, lean on their knees and say something to the man next to them, each in his own time. Between free throws the referee now steps in and takes the ball as it comes off the net. Before, it hung in the air waiting for him.",
	},
	{
		n: 1968,
		date: "2026-12-23",
		text: "3D games: players no longer jerk every couple of minutes. A 3D game is built in pieces, and where one ended and the next began, everyone's hips, head and arms used to jump for an instant, now and then a player spun right round. They carry straight on now, step and all. A rebounder no longer blinks across the floor as he goes for the ball either.",
	},
	{
		n: 1967,
		date: "2026-12-23",
		text: "3D games: players look planted on the floor now. Each shoe has its own soft shade under it that gets fainter as the foot comes up, where before there was one gray smudge under the whole player. Jersey numbers are a little crisper from far off. Phones also draw about a seventh fewer shapes a frame, out of the seats, the basket and what stands round the court.",
	},
	{
		n: 1966,
		date: "2026-12-23",
		text: "3D games: the sound breathes like a real broadcast now. When the ball is walked up the floor it goes quiet for a moment, then comes back up as everyone gets round the basket. The crowd, cheers and voices no longer come round in the same order over and over, with new crowd, cheer and floor recordings added. And no two arenas sound the same: each has its own horn, its own music and how much of it is played, an organist or none, and a louder or quieter crowd.",
	},
	{
		n: 1965,
		date: "2026-12-23",
		text: "3D games: tidied up after tonight's updates. A left-handed player's body no longer drops a couple of inches for a moment as he lands with the ball, the referees' review screen no longer blinks out at the edge of the picture, and after the final buzzer the camera stays on the players still out on the floor instead of following the ones leaving.",
	},
	{
		n: 1964,
		date: "2026-12-23",
		text: "3D games: a man setting a screen gets both feet down wide before he is hit, and stays on them a moment after, the way NBA screeners do. Before, his second foot often came down just as he was hit, so he looked like he was still sliding into it. The man with the ball also keeps his speed coming off the screen instead of slowing down at the screener's shoulder.",
	},
	{
		n: 1963,
		date: "2026-12-23",
		text: "3D games: a man who catches the ball and goes somewhere with it dribbles as soon as he sets off. Now and then one stood still holding it while his defender ran off guarding nobody, then flew across the floor at 28 to 34 feet a second to catch up, usually right after his pass.",
	},
	{
		n: 1962,
		date: "2026-12-23",
		text: "3D games: New Orleans plays in its own arena now, the real building level by level: blue seats down low with pale green and grey ones mixed in, blue steps on the sides, a warm ring of suites between two ribbon boards, the dim upper deck with its tan and grey seats, clusters of bright lights under the roof, and the scoreboard with two wide screens set deep between its ends, the score running right round over them and the arena's name standing on top. With the real Team Info file the sign is the arena's real one, and that part gets there with Apply Team Info in League Settings.",
	},
	{
		n: 1961,
		date: "2026-12-23",
		text: "3D games: Memphis plays in its own arena now, the real building level by level: charcoal seats round twelve straight sides, suites at two levels, the red terrace at one end with rows of white and wooden counters going up behind it, the blue way out to the floor, a dark dome on trusses like a wheel's, and the real scoreboard, one screen right round a square with the arena's name standing on top and a big one over each corner of the stands.",
	},
	{
		n: 1960,
		date: "2026-12-23",
		text: "3D games: players run like real people. A runner's back leg now drives out behind him and follows through, the way NBA men's do from a jog to a full sprint, instead of everyone running as if they were sitting down. Hips also no longer drop or jerk for a split second as a foot leaves the floor.",
	},
	{
		n: 1959,
		date: "2026-12-23",
		text: "3D games: a player chasing a loose ball too fast to stop can end up in the front row now. He catches himself on the people sitting there or lands in somebody's lap; they lean out of the way with their hands out, the photographers duck back, and a teammate pulls him up. The picture cuts to a camera down on the floor for it and shows it again in slow motion, and dives along the near sideline that the crowd used to hide get that replay too.",
	},
	{
		n: 1958,
		date: "2026-12-23",
		text: "3D games: Washington plays in its own arena now, built the way it looks this season: black seats with red steps up top, dark blue walls, two rows of suites over the sides, the boxes down low across the far side and at the two ends, a ring of screens under the roof, and the big scoreboard in four tiers with the arena's name around the top and four more screens over the corners. The arena's real sign shows once you press Apply Team Info.",
	},
	{
		n: 1957,
		date: "2026-12-23",
		text: "3D games: dunks and putbacks at the rim look right. A man dunking on a defender runs straight at the rim from his own side, instead of being swept around it faster than anyone can run. And a man who grabs a miss and goes right back up gets to the basket first, instead of the ball shooting in from wherever he caught it.",
	},
	{
		n: 1956,
		date: "2026-12-23",
		text: "3D games: teams get back on defense like NBA teams. Each man picks up the man he should and stays with him, they come back spread across the floor instead of in a bunch up the middle, and they stay close to the men who run ahead of the ball. When someone gets loose going to the rim, the nearest defender steps over to him and the others close in.",
	},
	{
		n: 1955,
		date: "2026-12-23",
		text: "3D game sound now follows how TV really mixes a game, worked out from real broadcasts with the announcers taken off. When a whistle stops play the floor goes quiet and you hear the building, then the floor comes back up as the ball is thrown in, and at the free throw line you hear the shooter's dribbles and the net. Shouts, whistles, horns and big cheers no longer jump out so far over the game, the crowd is brighter, and there are fewer sneaker squeaks.",
	},
	{
		n: 1954,
		date: "2026-12-23",
		text: "3D games: players stop out of a sprint the way NBA players do. They plant their feet out in front, sit back into it with their arms down by their sides, and stop side on. Then they turn to find the ball. Before, they spun round to the ball while they were still braking, over three or four short steps with their fists up in front.",
	},
	{
		n: 1953,
		date: "2026-12-23",
		text: "3D games on phones: players' arms and legs are as thick as they should be from far off, and their shadows follow their real outline. They came out a little thin before. All of it is drawn with a fifth fewer shapes a frame, so there is less work for your phone.",
	},
	{
		n: 1952,
		date: "2026-12-23",
		text: "3D games: great players pace themselves the way NBA stars do. When the play doesn't need them they take it easier than their teammates getting up and down the floor, guarding away from the ball and going after loose balls. On the ball they go as hard as anybody, so you can see them switch it on. A player who picks off a pass now takes it up the floor in stride instead of stopping first.",
	},
	{
		n: 1951,
		date: "2026-12-23",
		text: "3D games: more drives end in a pass out to a shooter. A player with the ball now knows where he is driving to as soon as he gets it, so he catches, goes, draws the help and kicks it out in a second or two, the way NBA players do. Before, he mostly drifted around with it and hardly ever threw it back out.",
	},
	{
		n: 1950,
		date: "2026-12-23",
		text: "3D games: rebounds, layups, hooks and loose balls fit the moment now. A man with nobody on him brings a rebound down and goes. In a crowd he tucks it under his chin with his elbows out, or a big man keeps it over his head till he finds somebody. Layups and hooks go up quicker or hang longer depending on who is shooting, how fast he is going and who is there to meet him. Before, each of them took the same time every time.",
	},
	{
		n: 1949,
		date: "2026-12-23",
		text: "Winning the title in 3D: the bench and the crowd are on their feet before the horn, the team piles together arm in arm with a real hug in the middle, and on the stage everyone packs in and reaches for the trophy as it goes up. The lift is filmed the way TV does it, the crowd soft behind them, and it runs smoother on phones. T-shirts no longer tear when somebody's arms go up.",
	},
	{
		n: 1948,
		date: "2026-12-23",
		text: "3D games: Orlando plays in its own arena now, the real building level by level: royal blue seats all the way round, dark ones in the clubs, five tiers of wooden boxes on one side, the gold walls in the corners, the bar up at the top of one end, and the new scoreboard, one screen right round an oval with the arena's name standing on top and a long curved one over each corner of the stands.",
	},
	{
		n: 1947,
		date: "2026-12-23",
		text: "3D games: screens look like NBA screens now. The big man gets there, plants his feet wide, sinks into it with his hands in low or folded across his chest, takes the hit without shuffling, and pushes off that wide base into his roll. The defender chasing the ball turns sideways to squeeze by, with an arm up over the screener. Before, the screener stood tall on narrow feet with his hands held out in front of him, still taking steps as he was run into.",
	},
	{
		n: 1946,
		date: "2026-12-23",
		text: "3D game sound, closer again to a real NBA broadcast. The bounce of the ball, passes and players' feet were made again to match how they sound on TV, with far fewer sneaker squeaks. You can hear bodies bump on screens and box outs, a player hit the floor, and the rim spring back when a dunker lets go. The crowd is quieter as the ball is brought up, builds through the possession, rises early on a fast break, and roars bigger.",
	},
	{
		n: 1945,
		date: "2026-12-23",
		text: "3D games: Brooklyn plays in its own arena now, the real building part by part: black seats all the way round, the bar shaped like the Brooklyn Bridge high over one end with its stone towers and cables, the terraces with glowing edges under it, a warm ring of suites, and the four-sided scoreboard whose screens lean in at the bottom under a round sign with the arena's name. Titles hang on one side and retired numbers on the other. With the real Team Info file the sign is the arena's real one, and that part gets there with Apply Team Info in League Settings.",
	},
	{
		n: 1944,
		date: "2026-12-23",
		text: "3D games: referees go to the monitor now. For a close out of bounds call late, a hard foul, a shot at the buzzer or a coach's challenge they look at it again at the scorer's table, the score bar says so, and one of them comes out and gives the ruling. They talk to people too: a player called for a foul comes over to plead his case and gets an answer, and coaches have a quiet word with them at free throws.",
	},
	{
		n: 1943,
		date: "2026-12-23",
		text: "3D games: Detroit plays in its own arena now, the real building level by level: black seats and red walls all the way round, the long red decks hung high over both sides, the ceiling glowing blue, the lounge on the floor behind one basket, the bars up behind the other, and the giant scoreboard with the arena's name standing on top.",
	},
	{
		n: 1942,
		date: "2026-12-23",
		text: "3D games: the courtside chairs were rebuilt. They have the home team's logo on their backs now, like the real ones, and look like padded chairs instead of flat black ovals along the bottom of the picture. The picture is lighter for a phone to draw too, with about one shape in seven gone and nothing you can see missing.",
	},
	{
		n: 1941,
		date: "2026-12-23",
		text: "3D games: players waiting off the ball look like NBA players waiting. A player far from the ball stands up tall with his weight on one leg, and one near it sits down in a wide stance with his chest over his feet, and he holds it for a few seconds the way real players do. He turns only when there's something to turn for. Before, everybody stood in the same half crouch and kept fidgeting.",
	},
	{
		n: 1940,
		date: "2026-12-23",
		text: "3D games: players dive for loose balls now. They lay out flat along the floor for one headed out of bounds or one somebody else is about to pick up, slide on their chest and scramble back up, or roll over at the sideline and get pulled up by a teammate while the front row claps. It happens two or three times a game, more from players who hustle, and never changes the score or who gets the ball.",
	},
	{
		n: 1939,
		date: "2026-12-23",
		text: "3D games: teammates set their screens at the right moment and stand their ground, instead of running along with the defender, so the player with the ball waits for the screen and comes off it faster, more like NBA players do. A shooter who jumps right back up for his own miss no longer loses his shooting motion.",
	},
	{
		n: 1938,
		date: "2026-12-23",
		text: "3D games: defenders go at a jump shooter the way NBA ones do. They used to slow down and stop short. Now they come at a run with a hand up, often leap past the shooter, leave him room to land, then turn around and get back into the play. Where each one goes comes from what a real NBA defender did from the same spot.",
	},
	{
		n: 1937,
		date: "2026-12-23",
		text: "3D games: the black squares and strips on the arena steps are gone. Some steps, rows and walls never got any light, mostly beside the aisles, at the corners and over the ways in. All twelve arenas that had them are lit again: Boston (which is also everybody's who has no arena of his own yet), Charlotte, Chicago, Cleveland, Dallas, Denver, Golden State, Los Angeles, Miami, New York, Philadelphia and Phoenix. Charlotte and Phoenix are also lighter for phones to draw.",
	},
	{
		n: 1936,
		date: "2026-12-23",
		text: '3D game sound, more like an NBA broadcast again. Every sound echoes the way it would in a real arena, an old hall or a small gym. There is about twice as much arena music, with an air horn, the band or the organ after a big home play. The crowd chants "M-V-P" for a home star at the line on a big night, "air ball", and "de-fense" on its own late in a close one. You hear players\' feet as they run by and land, a corner of road fans going up for their team\'s baskets, and the building getting quieter between plays. The home crowd also claps for made free throws now, and cheers when the road team misses one.',
	},
	{
		n: 1935,
		date: "2026-12-23",
		text: "3D games: the fans in the seats nearest the camera, behind the benches and along the baselines look like real people on phones now, with round heads and real arms, hands and clothes, instead of dark blocky shapes. Players' reflections show in the wood of the floor, on phones too. And it all takes less work: about a sixth fewer shapes to draw in every picture on a phone.",
	},
	{
		n: 1934,
		date: "2026-12-23",
		text: "3D games: everybody runs at real NBA pace. Fast breaks and runs back on defense get up to the speeds NBA players really reach, men build up to it over a couple of seconds instead of hitting a wall, whole teams no longer rush up the floor after a timeout faster than people can run, and nobody skips across the floor when he gets the ball right back. Results don't change.",
	},
	{
		n: 1933,
		date: "2026-12-23",
		text: "3D games: Atlanta plays in its own arena now, the real building part by part: black seats all the way round, the floor club sunk between the stands behind one basket, a lounge along one side and two floors of lit suites under a wooden canopy on the other, tall screens in the far corners and wide ones over the near ones, and one giant scoreboard screen that wraps all the way round. With the real Team Info file the arena's real name stands on top of it in lights, and that part gets there with Apply Team Info in League Settings.",
	},
	{
		n: 1932,
		date: "2026-12-23",
		text: "3D games: chase-down blocks. On some fast breaks that end in a block, a defender sprints the ball handler down from behind, takes off on one foot and swats the shot at the rim. Alley-oops look more real too: the lob is caught at different points of the jump, and about half are caught and thrown down with both hands.",
	},
	{
		n: 1931,
		date: "2026-12-23",
		text: "3D games: when a player drives, a teammate cuts to the rim behind him more often, the way NBA players do. Big men roll to the basket on time after a screen, cutters run straight at the rim without slowing down, and men on their way in keep going once the shot is up instead of braking or turning back.",
	},
	{
		n: 1930,
		date: "2026-12-23",
		text: "3D games: jump shooters move like NBA shooters after they land. They used to stand on the spot for a moment and then drift off sideways. Now most of them back away right away, square to the rim with their eyes on the ball, some step in after their miss, and they turn and run once it is in or somebody has it. Where each one goes comes from what real NBA shooters did from the same spot.",
	},
	{
		n: 1929,
		date: "2026-12-23",
		text: "3D games: players explode into their first steps. Before a player takes off he sets one foot behind him, gets low and leans the way he's going, then drives off that foot with his arms pumping, matched to real NBA game film. Before, he just stepped off nearly upright, often still turned sideways.",
	},
	{
		n: 1928,
		date: "2026-12-23",
		text: "3D games: you can hear the players now. They shout out screens and switches and call for the ball as they signal for it, coaches yell from the sideline, and the bench gets up and yells at a dunk, a block or a big three. The net, the rim and dunks have new recordings too, and the sound takes up less memory on phones.",
	},
	{
		n: 1927,
		date: "2026-12-23",
		text: "3D games: referees no longer drop into a split on the floor for a moment. It happened now and then as they ran up the floor, and after jumping ahead in a game.",
	},
	{
		n: 1926,
		date: "2026-12-23",
		text: "3D games: players no longer move together like a drill team when play stops. At free throws, whistles, made baskets, breaks and the final buzzer, each man reacts in his own time and does his own thing: one has his hands on his hips, one bends over to catch his breath, one just stands there.",
	},
	{
		n: 1925,
		date: "2026-12-23",
		text: "3D games: the player with the ball stays out top while he has it, the way NBA players do, instead of drifting in toward the rim. So screens for him are set up top where they belong, and he doesn't take the ball back over half court any more.",
	},
	{
		n: 1924,
		date: "2026-12-23",
		text: "3D games on phones: the stands are full of real people now. They used to be rows of round heads with no faces or arms until a phone had room for more, and now everybody sits, claps, stands up and waves from the first second. They are easier on the phone too, and games start smoother when a hurt player is on the bench in his own clothes. Highlight clips get the same crowd on every device.",
	},
	{
		n: 1923,
		date: "2026-12-23",
		text: "3D games: Indiana plays in its own arena now, the real building level by level: the curved barn roof on its green steel trusses, the big windows, the two levels of suites, the terraces and bar over one end, and the long, low scoreboard with its underside full of screens. Retired numbers hang on one side and titles on the other. With the real Team Info file the building has its real name sign, and that part gets there with Apply Team Info in League Settings.",
	},
	{
		n: 1922,
		date: "2026-12-23",
		text: "3D games: players turn the way people do. A player's head goes first, then his chest, then his hips and feet. A slow turn takes its time and a hard one is quick, timed to real NBA game film. Before, everybody turned in one piece at one speed. Phones also have less to work out for every frame.",
	},
	{
		n: 1921,
		date: "2026-12-23",
		text: "3D games: winning the title is a celebration now. The bench storms the floor, players hug and jump all over each other, and confetti in the team's colors comes down if they won it at home. Then the stage comes out: champions shirts and caps, the commissioner hands the trophy to the coach, and the team's best player lifts it with everybody around him. College national title games get it too.",
	},
	{
		n: 1920,
		date: "2026-12-23",
		text: "3D games: defenders keep apart from each other the way NBA defenders do. Two or three of them used to end up on the same spot, mostly around screens and drives. Now they spread out, stay closer to their own men, and still help on drives.",
	},
	{
		n: 1919,
		date: "2026-12-23",
		text: "3D games: Minnesota plays in its own arena now, the real building level by level: dark seats in eight straight sides, one ring of warm lit suites, a lit board over every way in upstairs, and the scoreboard with four big screens between open steel towers under a huge ring of bare truss. With the real Team Info file the arena's real name stands on that ring in lights, and that part gets there with Apply Team Info in League Settings.",
	},
	{
		n: 1918,
		date: "2026-12-23",
		text: "3D games: players show what just happened to them, each in his own way. A man called for a foul turns to the ref with his palms up, a blown layup gets hands on the head or one hard clap, a bad pass gets a hand to the chest, and on a big home run somebody waves the crowd up. It builds during the game, so a guy who has been getting calls against him argues more and a guy who keeps scoring lets it out more. Most of the time it's just his face, as often as real NBA players do it.",
	},
	{
		n: 1917,
		date: "2026-12-23",
		text: "3D games: the referees work the game like an NBA crew. Three of them split the floor, one under the basket and two up top, and trade jobs as the ball goes the other way. A raised fist stops play for a foul and an open hand for anything else, then the one who made the call shows what it was, reports it to the table and hands the ball in. They put three fingers up on a three and both arms when it drops, and they walk, jog and stay out of the players' way like real people.",
	},
	{
		n: 1916,
		date: "2026-12-23",
		text: "3D games: a man who gets dunked on goes down and gets up like a real player now. If he stays on his feet, he staggers back a few steps before he catches his balance.",
	},
	{
		n: 1915,
		date: "2026-12-23",
		text: '3D games: the sound is rebuilt to sound like an NBA game on TV. The crowd is minutes of real arena crowds now instead of short loops, so it rises and falls like one. The arena plays beats under possessions and gets "DE-FENSE" going, the refs\' whistles match real NBA whistles, and you can hear shoes, players and coaches shouting on the floor. Turn it on with the speaker button in a 3D game.',
	},
	{
		n: 1914,
		date: "2026-12-23",
		text: "3D games look a little sharper on most phones and are less work to draw. The picture has up to a third more pixels in it, and the game now sends the graphics chip half as many instructions for every frame, with no more memory used. Computers get the lighter half too. If a phone can't keep up with the sharper picture, it goes back to the size it had before by itself.",
	},
	{
		n: 1913,
		date: "2026-12-23",
		text: "3D games: ankle breakers. When a crossover or a cut really catches a defender leaning the wrong way, and the play pays off, he rocks back on his heels, puts a hand down, or goes all the way to the floor, then gets up and runs back into the play. How badly he is caught, his quickness and strength, and the ball handler's dribbling decide it. It comes a bit more than once a game, a full fall much less often, and it never changes a result.",
	},
	{
		n: 1912,
		date: "2026-12-23",
		text: "3D games: players talk with their hands now, about as often as in a real NBA game. They call for the ball when they're open, show a target before a pass, point out screens and switches, call the play coming up the floor and wave teammates to their spots. Every signal comes from what's happening in the play, and some players talk a lot more than others.",
	},
	{
		n: 1911,
		date: "2026-12-23",
		text: "3D games: poster dunks. When somebody goes up with a dunker and gets it, their bodies meet in the air and he is knocked back or put on the floor. The bench jumps up, the dunker stares him down, and then you get the replay. It comes about once a game, as in the NBA, and never changes a result.",
	},
	{
		n: 1910,
		date: "2026-12-23",
		text: "3D games: Houston plays in its own arena now, the real building level by level: black seats, two floors of open suites along the sides, big round columns in the corners, padded sheets under the roof, and the giant scoreboard that is one screen all the way around with another one inside it. With the real Team Info file the building has its real name sign, and that part gets there with Apply Team Info in League Settings.",
	},
	{
		n: 1909,
		date: "2026-12-23",
		text: "3D games show off the arenas. A game opens on the building with its name, then cuts to the tip. You also see it between quarters, at some timeouts and after the final, as a slow moving shot from up in the seats or down on the floor. Phones get their own lighter version.",
	},
	{
		n: 1908,
		date: "2026-12-23",
		text: "3D games: players look alive above the waist now. Their arms, shoulders and chest move the way NBA players' do, taken from real game film: hands come up and drop, arms swing and shake out, shoulders turn, each player in his own way. Before, their arms mostly hung in one place while their legs did the work.",
	},
	{
		n: 1907,
		date: "2026-12-23",
		text: "3D games: the player with the ball uses a screen more like an NBA player. He slows down and waits while it's coming, then bursts off the screener's shoulder and keeps going at the rim, instead of drifting over at one speed.",
	},
	{
		n: 1906,
		date: "2026-12-23",
		text: "3D games: players stop and start like they weigh something. Pulling up from a sprint, a player drops his hips and bends his knees into every braking step, keeps his chest down over his knees and finishes on a wide base, and taking off he stays low and drives out of his first steps, as real NBA players do on film. Before, he glided to a stop standing tall.",
	},
	{
		n: 1905,
		date: "2026-12-23",
		text: "3D heads in every 3D game and clip on phones. Recap clips used to play with flat drawn faces from start to finish, and a new game could take a minute or more to get its heads. Now each man's head is made once and kept on your phone, tonight's players get theirs before you open a game, and from then on he has it from the first second of any game or clip. The first night takes a few minutes to make them all. They're also lighter than before.",
	},
	{
		n: 1904,
		date: "2026-12-23",
		text: "3D games: catches no longer all look the same. A player reaches for a pass where it gets to him, high, low or off to a side, and takes longer to bring down one he caught over his head. After a jump shot he leaves his hand up and watches the ball until he has a reason to move, some players with both hands up, and passers follow through on long passes. Results don't change.",
	},
	{
		n: 1903,
		date: "2026-12-23",
		text: "3D games: Oklahoma City plays in its own arena now, the real building level by level: the blue walls and white panels, the open terraces and suites, the upper deck all the way round, and the scoreboard that is one big screen wrapped round four sides. With the real Team Info file the building has its real name sign, and that part gets there with Apply Team Info in League Settings.",
	},
	{
		n: 1902,
		date: "2026-12-23",
		text: "3D games: the ball moves on as soon as it does in the NBA. Players were waiting an extra beat before passing, most of all the man who brings it up, for a lane or a screen they had already waited for. Now it leaves his hands on time, and there are fewer possessions where one player holds it for more than six seconds. Results don't change.",
	},
	{
		n: 1901,
		date: "2026-12-23",
		text: "The Sportsbook takes bets on playoff series. A new Series tab in the playoffs has who wins each series, by how many games, whether it goes over or under a number of games, and the exact result, like Boston in 6. The odds move after every game, and each bet pays as soon as the series decides it.",
	},
	{
		n: 1900,
		date: "2026-12-23",
		text: "3D games on phones should stutter less. The phone could be building the next live game in the background the whole time you watched one, and now it never does that while a 3D game is playing. A game that was already built when you open it also gets ready on its own opening picture, so it starts sooner and without the freeze in its first second.",
	},
	{
		n: 1899,
		date: "2026-12-23",
		text: "3D games: defenders away from the ball stay a lot closer to their men, much nearer to how NBA defenders guard. They used to drift back into a crowd in front of the rim, most of all with the ball out past the arc. Now they stand up at their men, and still drop to the rim when somebody drives.",
	},
	{
		n: 1898,
		date: "2026-12-23",
		text: "3D games: a player who catches the ball on the run and goes straight up with it no longer shoots across the floor faster than a person can run, or jumps a couple of feet on the way.",
	},
	{
		n: 1897,
		date: "2026-12-23",
		text: "3D games: Milwaukee plays in its own arena now, built from real photos and seat views: black seats all the way up, a tunnel to the floor in every corner with a lit board over it, suites under a ribbon board that runs around the building, the open bar on top of one end, and the big four-sided scoreboard with four more boards over the corners. With the real Team Info file it says the arena's real name.",
	},
	{
		n: 1896,
		date: "2026-12-23",
		text: "Phone notifications in a shared league tell you a lot more. New ones: a close finish while there's still time to watch it (\"Down 1 in Dallas, 2:10 left\"), an injury to one of your regulars and when he's back, a player about to reach a big career number, and your week every Sunday with your place and next games. Trades lead with who got the best player and where that team stands next to you, the draft tells you who's left when you're on the clock, and a final score no longer gets cut off.",
	},
	{
		n: 1895,
		date: "2026-12-23",
		text: "Exhibition games show the right players and teams again. Faces used to come from whichever league you had open last, or were missing. Now real historical players have their photos, shoes and gear from Global Settings, players from your leagues look as they do there, and each team has its own uniforms, court, arena and score bug from that season.",
	},
	{
		n: 1894,
		date: "2026-12-23",
		text: "3D games: you can tell more from watching who runs a team. Players with the passing, dribbling and quickness for it keep the ball longer, before a pass and before their own shot, and the men who play off them move it on sooner, by as much as in real NBA games. Results don't change.",
	},
	{
		n: 1893,
		date: "2026-12-23",
		text: "3D games: when somebody drives, the players in the corner and on the wing on that side read it like NBA players. They let the drive come and slide up behind it to stay open for the kick-out, instead of running down to the corner ahead of it. Also, players running back no longer shoot forward faster than a person can run, and a screener no longer skips a few feet as he leaves his screen.",
	},
	{
		n: 1892,
		date: "2026-12-23",
		text: "3D games: Toronto plays in its own arena now, the real building level by level: black, gold and burgundy seats down low with blue ones up top, suites stacked over both ends under a pale curved ceiling, long gondolas hanging over the top rows, and the big four-sided scoreboard. With the real Team Info file the building has its real name sign, and that part gets there with Apply Team Info in League Settings.",
	},
	{
		n: 1891,
		date: "2026-12-22",
		text: "Phone notifications in a shared league: your own team's game is always in the day's news. If it was simmed or played before the rest of the day, you used to get another team's headline or a bye day instead.",
	},
	{
		n: 1890,
		date: "2026-12-23",
		text: "3D games: the man guarding the ball gets down in a real NBA stance. His feet stay wide apart instead of coming together as he slides, and right up on his man he bends at the waist and turns his chest a little to one side instead of standing up straight in front of him.",
	},
	{
		n: 1889,
		date: "2026-12-22",
		text: "3D games: ball handlers go at their man like NBA players. They cut hard from one side to the other far more often, as much as NBA players do, so he has to keep sliding with them. They also spin off him now, and pull the ball back through their legs when they stop and back out.",
	},
	{
		n: 1888,
		date: "2026-12-22",
		text: "Phone notifications in a shared league: no more \"Bye day ... No other games recently\" right after a day's real news. Some days it also came instead of that day's news, which now always arrives.",
	},
	{
		n: 1887,
		date: "2026-12-22",
		text: "On iPhones, leaving the game while a league was still opening and coming back to it no longer ends in an error (\"Attempt to iterate a cursor that doesn't exist\"): it picks up where it was. With college basketball on, a league also opens without waiting for the whole college season's box scores to be read; your school's next line on the scores bar fills in a moment later.",
	},
	{
		n: 1886,
		date: "2026-12-22",
		text: "3D games: San Antonio plays in its own arena now, the real building level by level: its eight-sided bowl, the boxes and party rooms over the corners, the open end, and the scoreboard with four leaning screens and more tucked underneath. With the real Team Info file the building has its real name sign, and that part gets there with Apply Team Info in League Settings.",
	},
	{
		n: 1885,
		date: "2026-12-22",
		text: "3D games: defenders contest jump shots like NBA defenders. Whoever gets close to the shooter puts a hand up at the shot, and most of them leave their feet. Running out at a man who just caught it, they often come with a hand up too. Before, more than half just watched the shot go up.",
	},
	{
		n: 1884,
		date: "2026-12-22",
		text: "3D games: Phoenix plays in its own arena now, the real building level by level: its eight-sided bowl, two rings of lit suites, the big square scoreboard, and video boards hung over all four sides under purple steel. With the real Team Info file the building has its real name sign, and that part gets there with Apply Team Info in League Settings.",
	},
	{
		n: 1883,
		date: "2026-12-22",
		text: "3D games: Denver plays in its own arena, built from real photos and seat views: black seats all the way up, two rings of suites with lit boards between them, the steel roof that fans out over each end, the big scoreboard with a screen on every side and four more over the corners. Its title banners and retired numbers curve around the ends of the building. With the real Team Info file it has its real name sign too.",
	},
	{
		n: 1882,
		date: "2026-12-22",
		text: "3D games: the arenas in Los Angeles, New York, Charlotte and Cleveland no longer have pitch black walls, floors and steps in the corners of the stands. Charlotte's stands also got some missing aisles.",
	},
	{
		n: 1881,
		date: "2026-12-22",
		text: "3D games: passes go around and over defenders the way NBA passes do. The passer throws from the hand on the open side, even when he is still turning, and with no way around the defender he throws it over the top. Far fewer passes slip right by a defender's body.",
	},
	{
		n: 1880,
		date: "2026-12-22",
		text: "3D games: players without the ball move more like NBA players. They ease into their next spot in time instead of dawdling and then lunging at it, make fewer pointless little bursts, stand when they have nowhere to go, and keep off the sidelines.",
	},
	{
		n: 1879,
		date: "2026-12-23",
		text: "3D games: layups and dunks look a lot less alike. Players now go up in 19 different ways taken from real game film, up from 3, and each one fits the shot: off one foot or two, how fast he's going, and where his hand has to get to. The same player won't lay it in the same way every time.",
	},
	{
		n: 1878,
		date: "2026-12-22",
		text: "3D games: the man guarding the ball plays defense with his hands now. He reaches one out at the ball or his man, or has both out or down low, and bends over more in his stance, like NBA defenders on game film. Before, his arms mostly hung at his sides as he slid.",
	},
	{
		n: 1877,
		date: "2026-12-22",
		text: "Nightly Recap story: on a game, the button by the X now opens that game's box score. The full recap video is still there, from the play button on the story's first and last pages.",
	},
	{
		n: 1876,
		date: "2026-12-22",
		text: "3D games: Dallas plays in its own arena now, the real building level by level: its stacked decks, the bowed scoreboard with more screens tucked underneath, and the big video boards over both ends. With the real Team Info file the building has its real name sign, and that part gets there with Apply Team Info in League Settings.",
	},
	{
		n: 1875,
		date: "2026-12-22",
		text: "3D games: Chicago plays in its own arena, built from real photos and seat views: the big oval scoreboard, the steep upper levels, the suites and the lit boards around the building. With real team info loaded, the real signs show too.",
	},
	{
		n: 1874,
		date: "2026-12-22",
		text: "3D arenas: every title your team wins in the league now hangs in the rafters. With the real Team Info file, Charlotte, Memphis, Minnesota, New Orleans, Orlando and Utah were missing theirs, because the real teams have no title banner to copy.",
	},
	{
		n: 1873,
		date: "2026-12-22",
		text: "3D games: Philadelphia plays in its real arena now. Dark seats all the way round, two rings of screens with the suites between them, four long rows of court lights, and the big curved screens over the court with two more bands of screens above them. Title banners hang back over one end and retired numbers in front of them. With the real Team Info file the building has its real name sign, and that part gets there with Apply Team Info in League Settings.",
	},
	{
		n: 1872,
		date: "2026-12-22",
		text: "Real Calendar leagues: everyone signed before the season, re-signed players included, can now be traded from Dec 15. No more waiting until Jan 15 for re-signings, and it counts for players already signed this season.",
	},
	{
		n: 1871,
		date: "2026-12-22",
		text: "Catching up on a shared league is a lot quicker, most of all on phones. Devices were sometimes sending other people's games back to the league as if they were new, which made everyone download them again and could put an injury back a day. That's fixed, and when two people play a game at the same moment, both games' stats now count.",
	},
	{
		n: 1870,
		date: "2026-12-22",
		text: "3D games: the man with the ball changes pace like an NBA player. He slows right down to look his man over, then bursts and keeps going, instead of jogging along at one middling speed.",
	},
	{
		n: 1869,
		date: "2026-12-22",
		text: "3D games: players carry themselves like real athletes. They used to take a new random posture almost every second, with chests bobbing up and down and arms flying out for no reason. Now they hold themselves the way real players do on film, and it's their steps and speed that move them.",
	},
	{
		n: 1868,
		date: "2026-12-22",
		text: "3D games: passes are thrown like NBA passes now, hard and on a line instead of floated. How fast each one goes comes from more than 4,000 real NBA passes, by distance, and better passers put more on it. Players also load the ball at the hip before they let it go.",
	},
	{
		n: 1867,
		date: "2026-12-22",
		text: "3D games: Miami plays in its real arena now. Red seats with gold flames running through them, the steep upper decks, two rings of screens over the court with a burning ball in the middle, and big screens in the corners. With the real Team Info file the building has its real name and flame, and that part gets there with Apply Team Info in League Settings.",
	},
	{
		n: 1866,
		date: "2026-12-22",
		text: "3D games: defenders protect the rim. Whoever is right there on a layup, floater or dunk now goes up with the shooter, hands high, instead of standing and watching the ball go in.",
	},
	{
		n: 1865,
		date: "2026-12-22",
		text: "3D players' bodies move more like real ones: arms stay outside the body and hang off the shoulders, waists only turn as far as a real one does, muscles swell as they work, and chests no longer snap forward when a shot is contested. White patches on bare shoulders and throats are gone too.",
	},
	{
		n: 1864,
		date: "2026-12-22",
		text: 'Fixed the game sometimes not opening at all on a phone ("Safari can\'t open the page"), every time you tried. It could happen after pressing Update and refresh while an even newer version was still downloading.',
	},
	{
		n: 1863,
		date: "2026-12-22",
		text: "3D games: teams with their own arena now play in it in older seasons too, instead of Boston's building. The Warriors, for example, are at home in their own arena in any season, not just from 2020 on.",
	},
	{
		n: 1862,
		date: "2026-12-22",
		text: "3D games: players who are standing, waiting, helping or guarding now hold themselves more like NBA players on film. Men guarding the basket set their feet wider and bend over more than men on offense, and arms hang the way real ones do when a player is walking or standing around.",
	},
	{
		n: 1861,
		date: "2026-12-22",
		text: "3D games: after the final buzzer, and whenever play is stopped, players now walk like people do: up straight, heel first, arms swinging. No more creeping around in a crouch, spinning on the spot, or legs snapping into place when they stop to shake hands.",
	},
	{
		n: 1860,
		date: "2026-12-22",
		text: "Golden State has its own arena in 3D: Chase Center, built from photos of the real one, with its big leaning scoreboard, the screens over the stands, the lit boxes along the sides and the wood bar over one end. The Warriors play in it from 2020 on. With the real Team Info file the scoreboard has the arena's real sign.",
	},
	{
		n: 1859,
		date: "2026-12-22",
		text: "3D games: players move on their feet like real NBA players, with and without the ball. No more tapping their toes: steps are longer and slower, the foot folds up behind them as they run, and going sideways they push off, glide and close instead of pattering. Every step's length, speed and foot lift is matched to real game film.",
	},
	{
		n: 1858,
		date: "2026-12-22",
		text: "Daily Schedule: on a computer, the best live game now plays in 3D by itself when you open today's page. Stop watching turns that off for the day. On phones, one slim row with the score and Start 3D takes the place of the big picture. The header and the ticker keep going while you watch there.",
	},
	{
		n: 1857,
		date: "2026-12-22",
		text: "College tournaments are played on their real floors in 3D. Early-season events like the Maui Invitational, Players Era, Battle 4 Atlantis and Paradise Jam have the event's own court, 22 more conferences have the one from their 2026 tournament, and the NCAA Tournament has a floor for every site from 2027 on. It's in the real Team Info file: new leagues have it, and existing ones get it with Apply Team Info in League Settings.",
	},
	{
		n: 1856,
		date: "2026-12-22",
		text: "3D bodies move like real ones: backs bend and round instead of staying stiff as a board, shoulders rise and reach with the arms, and chests and waists are as deep as a real athlete's.",
	},
	{
		n: 1855,
		date: "2026-12-22",
		text: "3D games: jerseys sit down on players' shoulders again, with no gap under the straps, and shorts stay closer to the leg as they run.",
	},
	{
		n: 1854,
		date: "2026-12-22",
		text: "Daily Progs now finish on the last day of the regular season instead of running through the Finals, so teams that miss the playoffs get all of their players' progs too, and nobody progs during the playoffs. College players finish before their conference tournaments. It starts next preseason: a season already under way finishes as it began.",
	},
	{
		n: 1853,
		date: "2026-12-22",
		text: "Los Angeles has its own arena in 3D: Crypto.com Arena, built from photos of the real one, with its round scoreboard, the two big screens over one end, three rings of lights along the suites and the gold-framed lounge. The Lakers play in it, and the Clippers through 2024. With the real Team Info file the scoreboard has the arena's real sign.",
	},
	{
		n: 1852,
		date: "2026-12-22",
		text: "3D games: the TV camera is now where a real broadcast's is, higher up and a little wider, and it holds its zoom during a possession instead of drifting in and out. The fans along the bottom of the screen are cleaned up too: no more blocky bodies, pointy arms or black wall. If you moved or zoomed the camera yourself, press Reset TV under the gear, Camera, to see the new view.",
	},
	{
		n: 1851,
		date: "2026-12-22",
		text: "3D players have real necks: shaped like a man's, with the muscles running up behind the ears, and they now bend and turn with the head the way a spine does, at every angle.",
	},
	{
		n: 1850,
		date: "2026-12-22",
		text: "Same game parlays in the Sportsbook. Put as many picks from one game as you like in a parlay, and mix them with picks from other games, live games too. Picks from the same game are priced together, so ones that tend to happen together pay less than they would multiplied. Only picks that can't all win are turned down, and if a player sits out, his pick comes off and the rest is priced again.",
	},
	{
		n: 1849,
		date: "2026-12-22",
		text: "3D games on computers are sharp again at full size. Slow frames while a game was still being built could leave the picture blurry for days.",
	},
	{
		n: 1848,
		date: "2026-12-22",
		text: "On computers, players in 3D games get their real 3D heads within seconds instead of staying flat while the game builds. They're lighter from the normal camera, with the full detailed head when the camera is close, and heads your device has already made are kept from one update to the next.",
	},
	{
		n: 1847,
		date: "2026-12-22",
		text: "Bet on games while they're being played, pro and college. The spread, moneyline, total and every player and team prop move with the score, the clock and what each player has so far, and each player's count is right beside his line. Tap the money icon on a live game in the Daily Schedule to get to them. The spread and total close with two minutes left, and bets pay out once the game is over on your screen.",
	},
	{
		n: 1846,
		date: "2026-12-22",
		text: "3D games: players' shorts stay whole. Their legs no longer show through them or tear holes in them as they run, cut and slide.",
	},
	{
		n: 1845,
		date: "2026-12-22",
		text: "A live college national title game no longer gives away its champion. The title, the Most Outstanding Player, the season's awards pages, the news about them and the final Top 25 come out when it ends.",
	},
	{
		n: 1844,
		date: "2026-12-22",
		text: "The row of live games at the top no longer has the Sportsbook's money icons. They're still on the Daily Schedule's games.",
	},
	{
		n: 1843,
		date: "2026-12-22",
		text: "See who's watching: every live game in a shared league has an eye with the logo of each team whose device has it on right now, yours included. It's in each box of Today's Games, on the live game cards, and in the corner of the picture while you watch, full size too.",
	},
	{
		n: 1842,
		date: "2026-12-22",
		text: "A finished game's page has a Story button by its score, next to the replay's play button. It opens the Nightly Recap at that game, and it's there whenever the game has a story, replay or not.",
	},
	{
		n: 1841,
		date: "2026-12-22",
		text: "Late possessions in 3D games look like the NBA's. With the last shot of a quarter to play for, one man keeps the ball out top while everybody else spreads out, and they go with a few seconds left. A man about to be fouled on purpose runs away from it instead of standing there waiting. And teams push the ball up the floor when they're in a hurry and walk it up when they have time.",
	},
	{
		n: 1840,
		date: "2026-12-22",
		text: "New random players leagues now start with the game's made-up teams. If you have Team Info in Global Settings, a Teams switch on the New League page picks Fake or Real.",
	},
	{
		n: 1839,
		date: "2026-12-22",
		text: "Free throw shooters in 3D games no longer do crossovers and other dribble moves at the line. Each player has a simple routine of his own: he stands up straight, bounces the ball one to four times with his shooting hand, looks at the rim and shoots.",
	},
	{
		n: 1838,
		date: "2026-12-22",
		text: "The Sportsbook has a whole new look, pro and college: every game, player and team in its own colors with the prices beside it, a page for each game with both teams' props side by side, and one bet slip that keeps your picks as you go from game to game. A small money icon by every game to come takes you straight to its page in the Sportsbook.",
	},
	{
		n: 1837,
		date: "2026-12-22",
		text: "After the final horn in a 3D game, a player picks the ball up and tosses it to an official. Before, it lay on the floor and then vanished to the sideline when the postgame interview came on.",
	},
	{
		n: 1836,
		date: "2026-12-22",
		text: "The Daily Schedule looks right in a very narrow window: nothing runs together or off the edge. On phones, a live game's quarter and clock are on one line, clear of the scores.",
	},
	{
		n: 1835,
		date: "2026-12-22",
		text: "College pages no longer give away a game that is still being played live. Injuries, conference ranks, records, projected brackets and tournament brackets all read as they did before tip-off until it ends.",
	},
	{
		n: 1834,
		date: "2026-12-22",
		text: "Fewer city skylines on the built-in teams' courts: only New York, Chicago, St. Louis, Toronto and Taipei keep theirs. Dallas and the other eleven have something of their own team's instead.",
	},
	{
		n: 1833,
		date: "2026-12-22",
		text: "All 104 built-in teams have new home courts, redone to look like NBA floors: real-looking maple, parquet and herringbone, solid and two-tone keys, colored borders and lines, the name on the baselines and the city on the sideline. Each has something of its own, like the city's skyline or palm trees stained into the wood. Customize Court has it all too.",
	},
	{
		n: 1832,
		date: "2026-12-22",
		text: "On the Real clock, the card on the league clock at the top now always counts down to the end of the day, with the time till the next tip on its own line. Before, the big number was the time till the next tip, so it looked like the day was about to end.",
	},
	{
		n: 1831,
		date: "2026-12-22",
		text: "The News Feed is all new: a day at a time, each story told once, the biggest first. The best games, stars hurt or back from a long absence, trades and signings, streaks, award races, clinches, awards and the draft, with your own team's news counting for more. One row of buttons picks a kind of news. The Dashboard's League Headlines are the same stories, and college has all of it too.",
	},
	{
		n: 1830,
		date: "2026-12-22",
		text: "The Knicks have their own 3D arena: Madison Square Garden's round bowl, with the bridges hanging over the upper seats, the ring of suites, the wood ceiling fanning out from the middle and its own scoreboard. It shows for New York home games from 2014 on. Its real name is up on the scoreboard once your league has the real Team Info.",
	},
	{
		n: 1829,
		date: "2026-12-22",
		text: "The smaller live 3D games on today's Daily Schedule now look just like they do when you watch them alone: the home team's own score bug, arena, ads and broadcast. A new Full screen button under them fills the window with all of the games, and the buttons next to it can now show just one.",
	},
	{
		n: 1828,
		date: "2026-12-22",
		text: "In Today's Games beside a live game, what's going on in each one (\"MIA back from 20 down\") is shown in full, and every box is laid out the same way.",
	},
	{
		n: 1827,
		date: "2026-12-22",
		text: "Hair and beards on 3D heads no longer glitch. Beards wrap the jaw in one piece with no slits or jagged chunks, short hair is smooth instead of speckled and patchy, and long hair doesn't turn gray from the side. That goes for close-ups, players far off, and the lighter heads phones use.",
	},
	{
		n: 1826,
		date: "2026-12-22",
		text: "All 104 of the game's own teams have a brand new home floor: real city skylines, mountains, palms, sheet music, snowflakes and more stained into the wood, patterns in the lane, and the city and name on each baseline in the team's own lettering. Customize Court has it all under Floor art, so you can build your own. Teams with a real floor or one you made keep it.",
	},
	{
		n: 1825,
		date: "2026-12-22",
		text: "In 3D games, the name tag under the man with the ball is bigger and easy to read. It grows with the picture, so it's as readable full size as it is on a phone or in one of the small games.",
	},
	{
		n: 1824,
		date: "2026-12-22",
		text: "Players in 3D games move like real ones when they run, cut, slide, stop and backpedal. How they lean, bend their knees, turn their shoulders and carry their arms was learned from film of real NBA games instead of made by hand, and each player goes about it a little in his own way.",
	},
	{
		n: 1823,
		date: "2026-12-22",
		text: "Sportsbook: Futures and Awards stay open while games are live, at the prices from before those games tipped off. They only close during live games in the last week of the regular season and the playoffs.",
	},
	{
		n: 1822,
		date: "2026-12-22",
		text: "3D games are spaced like today's NBA: men without the ball spread out around the three-point line instead of drifting into the lane, big men who can shoot stand outside, and everybody stands a step deeper behind the arc. Where a man shoots from now depends on who he is: some live in the corners, guards who make their own threes pull up above the break and deeper. Shot charts show it too. Results and stats are unchanged.",
	},
	{
		n: 1821,
		date: "2026-12-22",
		text: "The Nightly Recap button is up in the Daily Schedule's calendar bar, next to the date, so the games start higher on the page. On a phone it's just the icon.",
	},
	{
		n: 1820,
		date: "2026-12-22",
		text: "Smart Late Game (League Settings, off unless your league turns it on) goes further: with minutes left, teams behind hurry and teams ahead run the clock, more and more as time runs out. Coaches call timeouts late the way NBA coaches do, teams crash the boards for a last chance, miss a free throw on purpose when that's all that's left, and starters sit sooner once a game is decided.",
	},
	{
		n: 1819,
		date: "2026-12-22",
		text: "The X that closes the Nightly Recap, its video and a few other pop-ups shows up white again in the dark theme, instead of black on black.",
	},
	{
		n: 1818,
		date: "2026-12-22",
		text: "Daily Schedule: the Final tab on a card stays readable when your mouse is on it.",
	},
	{
		n: 1817,
		date: "2026-12-22",
		text: "No more crab walk in 3D games: after the final buzzer, and whenever play is stopped, players turn and walk where they're going instead of shuffling off sideways with their knees bent.",
	},
	{
		n: 1816,
		date: "2026-12-22",
		text: "Every final on the Daily Schedule has a couple of lines on how it was won and what it means. Tap its headline for the whole recap.",
	},
	{
		n: 1815,
		date: "2026-12-22",
		text: "The ads in 3D arenas now run the way they do at real games: the boards round the floor show one sponsor at a time and change every 30 seconds of the game clock, and the arm by the glass, the padding under it and the ends of the scorer's table keep the same one all night. With Team Info, NBA arenas (all but Brooklyn and Detroit so far) have the sponsors their boards really show this season, and national TV games have the NBA's own partners. Leagues get them with Apply Team Info in League Settings.",
	},
	{
		n: 1814,
		date: "2026-12-22",
		text: "On a computer, the live 3D games on today's Daily Schedule can now be a quad box: up to four games, all the same size, instead of one big one with the others under it. The two small buttons under the picture switch between the two. In the quad box, tap a game to hear that one, and full size shows all of them.",
	},
	{
		n: 1813,
		date: "2026-12-22",
		text: "The Daily Schedule tells you at a glance what's live, what's over and what's still to come: games are grouped under Live, Final and Coming up, and live games are marked in red.",
	},
	{
		n: 1812,
		date: "2026-12-22",
		text: "The seats in 3D arenas are in the team's color again: for about half the teams they had come out solid white, most of all behind the fans at the bottom of the picture. Those last rows now fall into the dark, the way they do on a real broadcast.",
	},
	{
		n: 1811,
		date: "2026-12-22",
		text: "Daily Schedule cards are shorter: the spread is up by the game's time or Final, and a final's Story button is on the team colors with the score. Tap a final's headline to read its recap.",
	},
	{
		n: 1810,
		date: "2026-12-22",
		text: "Exhibition games work again: they were getting stuck on Simming.",
	},
	{
		n: 1809,
		date: "2026-12-22",
		text: "There's a new league setting, Smart Late Game, that has teams play the end of a quarter and a close game the way NBA teams do. They hold for the last shot, go two for one, foul when they have to, shoot more threes when they're behind, and go to their best player. It starts off, so nothing changes unless your league turns it on.",
	},
	{
		n: 1808,
		date: "2026-12-22",
		text: "Screens in 3D games look more like the NBA's. More ball screens are set out top instead of close to the basket, big men set more of them, some come right after a pass, and a man running off a screen gets the ball more often.",
	},
	{
		n: 1807,
		date: "2026-12-22",
		text: "In 3D games, the signs inside Boston's, Cleveland's and Charlotte's arenas show the arena's real name when the league has real team info. Boston's scoreboard also has its name sign on top now, as the real one does.",
	},
	{
		n: 1806,
		date: "2026-12-22",
		text: "In 3D games, a player who grabs a rebound keeps moving: he comes down going the way he was going and drifts away from the men around him, instead of landing and standing there. If he dribbles it out himself he gets up the floor sooner. Defenders who go on to get the rebound also start closer to the rim, as NBA ones do.",
	},
	{
		n: 1805,
		date: "2026-12-22",
		text: "After a 3D game, everybody on both benches comes out onto the court to greet the other team, then heads off. After an ordinary game it's relaxed: a stroll, a quick hand, a hug here and there. After a game winner, the whole bench runs out and mobs the man who hit it first.",
	},
	{
		n: 1804,
		date: "2026-12-22",
		text: "Every game on the Daily Schedule is now a card the same size, in one grid: the big story at the top is gone, and finals sit with the games still to come. The Nightly Recap is a small button over the games.",
	},
	{
		n: 1803,
		date: "2026-12-22",
		text: "Charlotte's home games in 3D are now in its own arena, built from the real building, with its big four-sided scoreboard. In every arena, the fans in the stands now have legs and feet, so the rows no longer look empty from the side or from above.",
	},
	{
		n: 1802,
		date: "2026-12-22",
		text: "Players in 3D games are as tall as they're listed. They had been drawn 3 to 6 inches short, guards most of all, which made everybody look small next to the 10-foot rim. Coaches, referees and everyone else in the 3D scenes got the same fix.",
	},
	{
		n: 1801,
		date: "2026-12-22",
		text: "On a computer, today's Daily Schedule plays up to four live games in 3D at the same time: the one you're watching big, and the next best three under it. Tap one of them to go to it.",
	},
	{
		n: 1800,
		date: "2026-12-22",
		text: "3D games open much faster on phones. The picture comes up once the start of the game is built, about 6 seconds in instead of 30 on a recent iPhone, and the rest is built while you watch.",
	},
	{
		n: 1799,
		date: "2026-12-22",
		text: "3D games run smoother, on computers most of all. They no longer freeze for a moment when the teams huddle at a timeout, they don't slow down as more of the game loads in, and a late frame no longer makes the picture jump.",
	},
	{
		n: 1798,
		date: "2026-12-22",
		text: "The Daily Schedule's current day now shows only that day's games: last night's scores and stories are off it and stay on last night's own page. Before the first final, the day opens with its games. Sim CPU games moved to the bottom of the page, where Sim here is on the other devices.",
	},
	{
		n: 1797,
		date: "2026-12-22",
		text: "In 3D games there's no longer a black strip behind the fans courtside at the bottom of the picture. The front rows of the stands are there now, full of people, in every arena.",
	},
	{
		n: 1796,
		date: "2026-12-22",
		text: "Players in 3D games now really lean on each other: bodies meet on screens and box-outs instead of leaving air between them, hands and forearms go on the man, and a big man posting up turns his back to the basket and backs into his defender. The ball and the hands on it also stay out of teammates standing close by.",
	},
	{
		n: 1795,
		date: "2026-12-22",
		text: "The game winner in the Nightly Recap plays out properly in 3D: the shot, the team celebrating at the horn, then the whole slow-motion replay, instead of freezing halfway into it. The score is also right from the clip's first frame.",
	},
	{
		n: 1794,
		date: "2026-12-22",
		text: "The Daily Schedule is now a real league hub: a lead story, headlines and league news up top, and one card per game with its headline, both players and the line. The Live Games page is part of it: tap a live game at the top and it plays there in 3D, with all of today's games beside it and a Full game button for the box score and plays.",
	},
	{
		n: 1793,
		date: "2026-12-22",
		text: "The Real clock now runs the playoffs too: every playoff game tips off at its own time and plays out live for everybody, all the way to the title. A playoff night waits for anyone who hasn't played their own game yet, however long it takes. The top of the page says who the league is waiting for, and they get a notification. With Sim my games at tip on, your game is simmed at its tip and nobody waits for you. Whoever is in charge of simming can still press One Day to move on. The Finals MVP race and a few other pages also no longer give away a playoff game that's still being played live.",
	},
	{
		n: 1792,
		date: "2026-12-22",
		text: "Leaving a 3D game just after opening it no longer breaks the page with an error.",
	},
	{
		n: 1791,
		date: "2026-12-22",
		text: "Players in street clothes on the 3D bench look like themselves again: hoodies, shirts and jackets sit close to the body instead of puffing out at the waist, and a jean jacket no longer has the shirt under it showing through in torn patches.",
	},
	{
		n: 1790,
		date: "2026-12-22",
		text: "The Sim here button on today's Daily Schedule is now at the bottom of the page, so it's harder to hit by accident.",
	},
	{
		n: 1789,
		date: "2026-12-22",
		text: "Hover over the auto play timer or the league clock at the top (hold it down on a phone) for a card with the time left till the next sim or tip, the games still to tip and how long each has, the next few days of the schedule and who's in charge of simming.",
	},
	{
		n: 1788,
		date: "2026-12-22",
		text: "3D games now open in the TV camera, framed like a real game broadcast. The old view is still there: gear, Camera, Spot, Broadcast. A camera you picked yourself stays as you had it.",
	},
	{
		n: 1787,
		date: "2026-12-22",
		text: "3D games no longer freeze for 2 to 3 seconds at the opening tip on phones with sound on. The same freeze could come back later in a game that was still being built, and that's gone too. A phone that runs low on memory during a game also stays on simpler graphics for the rest of it, instead of trying finer ones again and stuttering.",
	},
	{
		n: 1786,
		date: "2026-12-22",
		text: "A simmed day reaches everybody much sooner. The scores, stats and standings now go up to the cloud first, all together, and the saved replays follow right behind them.",
	},
	{
		n: 1785,
		date: "2026-12-22",
		text: "The floor in 3D games is crisp now. The court's lines, logos and lettering used to come out blurry and broken up when the camera looked across the floor. They now stay sharp and solid from every camera, on phones and computers. From the TV camera, the near sideline no longer runs across the fans and chairs in front of it.",
	},
	{
		n: 1784,
		date: "2026-12-22",
		text: "Game previews on the Daily Schedule are rebuilt. The headlines now draw on about 50 kinds of stories (streaks, standings races, star duels, former teams, debuts, milestones, injuries, back-to-backs, last season, playoff series) and don't repeat the same line all night, with two more facts under each one.",
	},
	{
		n: 1783,
		date: "2026-12-22",
		text: "TV network logos no longer blow up to a huge size next to a game on the Daily Schedule. They're now the same height as the team logos beside them.",
	},
	{
		n: 1782,
		date: "2026-12-22",
		text: "Live games are listed from most to least exciting, in the scores at the top, on Live Games and on the Daily Schedule. Two good teams in a close game now score a little higher than two bad ones. Auto switch on Live Games goes by the same number you see: it stays on the most exciting game, and only leaves when another is clearly ahead or its game is on a break or over.",
	},
	{
		n: 1781,
		date: "2026-12-22",
		text: "On the Real clock, each day now starts 30 minutes before its first game instead of always at 5 PM ET. Most nights that means less waiting for the first tip, and live games that play out a little slower.",
	},
	{
		n: 1780,
		date: "2026-12-22",
		text: "The sideline reporter in 3D games no longer stands in front of the home bench talking into the mic while the game is on. The reporter sits courtside next to the bench, watches the game, and gets up for the interview after it. The suit is a real one now, and reporters, photographers and table crew have bodies that fit their faces.",
	},
	{
		n: 1779,
		date: "2026-12-22",
		text: "When a league applies Team Info, its past seasons now get the team the franchise really was that year: Washington before 1998 is the Bullets, Oklahoma City before 2009 is the Sonics, and so on. The real Team Info also has more in it: uniforms for the 15 teams that folded by 1955, the new Rockets, Timberwolves, Magic and Jazz looks, and the arena every team played in, season by season.",
	},
	{
		n: 1778,
		date: "2026-12-22",
		text: "Every live game has an excitement score from 0 to 100, by the flame: on the live scores up top, the Daily Schedule, the box score you get by holding a score, and Live Games. It goes by how much the next basket matters, plus runs, comebacks, lead changes and big scoring nights.",
	},
	{
		n: 1777,
		date: "2026-12-22",
		text: "Today's Daily Schedule is laid out like past days. Top stories cover the games already played and the big ones still to come, then the games are grouped as live, coming up and final, two across on a computer. Every finished game has a Story button that opens the Nightly Recap at that game, so you no longer wait for the whole night to end. It works for college too.",
	},
	{
		n: 1776,
		date: "2026-12-22",
		text: "Real clock auto play has a 3D speed: 1x, 1.25x, 1.5x, 1.75x or 2x, picked in the Auto Play Scheduler. Live games play in 3D at that speed for everybody, and the faster it is, the more plays you see. On a 20-minute day, 2x shows about 60% more plays than 1x.",
	},
	{
		n: 1775,
		date: "2026-12-22",
		text: "New page: Live Games, in the League menu and at the front of the live scores up top. One picture jumps by itself to the best game on right now (close finishes, comebacks, big nights), with every other live game listed beside it. Tap a game to stay on it. On a phone, a game starts on the 2D court and goes to 3D once it's built.",
	},
	{
		n: 1774,
		date: "2026-12-22",
		text: "When you watch a live game in 3D on the league's clock, its score and time at the top of the screen now match the 3D game. On short league days the two could be most of a minute apart.",
	},
	{
		n: 1773,
		date: "2026-12-22",
		text: "3D games on phones have 3D heads again, the same players' heads a computer shows. Phones use a much lighter copy of each head, so a game takes about the same memory as with the flat drawn faces. A game still opens on the flat faces until all the heads are ready.",
	},
	{
		n: 1772,
		date: "2026-12-22",
		text: "At halftime of a live 3D game, the score bug and the arena's scoreboard say HALF, not END Q3.",
	},
	{
		n: 1771,
		date: "2026-12-22",
		text: "Cleveland has its own arena in 3D games. The real building's stands, suites and floor seats are there, along with its big scoreboard of four leaning screens. Cleveland's home games from the 2020 season on are played in it.",
	},
	{
		n: 1770,
		date: "2026-12-22",
		text: "3D players on a fast break now float it or hook it up in the lane instead of stopping for a plain jumper. A tipped rebound no longer goes through the head of the man who tipped it, and a defender running back late runs to the shooter instead of jumping to him.",
	},
	{
		n: 1769,
		date: "2026-12-22",
		text: "Opening a 3D game partway through is quicker, most of all late in it. Only the quarter you come in on has to be worked through now, not everything since the opening tip.",
	},
	{
		n: 1768,
		date: "2026-12-22",
		text: "3D players no longer skip across the floor after a rebound. Two defenders no longer end up on the same man with somebody left open, so whoever guards the ball backs off when a team runs out the clock.",
	},
	{
		n: 1767,
		date: "2026-12-22",
		text: "3D players' feet and arms now bend where real ones do. Shoes flex at the toes when a player pushes off, runs or kneels, soles sit flat on the floor instead of tipping onto their edge, and a turned palm turns the whole forearm, not just the wrist.",
	},
	{
		n: 1766,
		date: "2026-12-22",
		text: "In 3D games the horn now goes right as the clock hits 0.0, not up to a second after. Clips, recaps and games opened partway through show every player exactly where the full game has him.",
	},
	{
		n: 1765,
		date: "2026-12-22",
		text: "Full 3D games on phones are built about a fifth faster before they come up. The players' footwork is now worked out while you watch instead of all of it up front.",
	},
	{
		n: 1764,
		date: "2026-12-22",
		text: "Games live on the league's clock are now built in 3D while you're on any other page, your own team's first. Tap one that's ready and there's nothing left to build, so it opens far sooner, most of all on phones. And no live game sits waiting anymore once its 3D is ready.",
	},
	{
		n: 1763,
		date: "2026-12-22",
		text: "3D games: a player who comes off a screen away from the ball gets the pass about a third more often, closer to how often it happens in the NBA. Those screens are set for the player the ball is going to next, and teammates no longer wander into each other's space.",
	},
	{
		n: 1762,
		date: "2026-12-22",
		text: "3D ball handlers run one way and whip straight back far less often, close to how often real ones do. They ease off after coming off a screen and curve toward their shot sooner. Defenders double back less too.",
	},
	{
		n: 1761,
		date: "2026-12-22",
		text: "3D players' ankles and wrists only bend as far as real ones do. Toes point up on a player with his legs out, and heels come up when he kneels or pushes off. Before, feet could lie flat in line with the shin or fold right back on it.",
	},
	{
		n: 1760,
		date: "2026-12-22",
		text: "The 3D Team Day scenes on the roster page look much better: everybody wears real, loose clothes that hang properly when they sit or hold a phone, the rooms are lit more naturally, and a street or a night sky goes by outside the bus and plane windows. Their real 3D faces are in sooner, and most of the scenes are lighter on phones than before.",
	},
	{
		n: 1759,
		date: "2026-12-22",
		text: "Rebounds in 3D games are fought for. About one miss in seven is tipped before anybody has it, as in the NBA: off a teammate's fingers, off one of theirs, or out of a man's own hands so he has to go up again, with the men around it going up too. The rebound still goes to the player in the box score.",
	},
	{
		n: 1758,
		date: "2026-12-22",
		text: "3D games are built in much shorter pieces, so highlight clips and recaps wait less, and on computers a full game comes up sooner.",
	},
	{
		n: 1757,
		date: "2026-12-22",
		text: "3D passes across the court are shorter, closer to the NBA's: a man about to throw one moves toward his teammate first instead of heaving it from where he caught it, and a teammate far from the shooter is no longer handed the ball with a second left for him to get it there. Half-court passes of 28 to 40 feet went from about 34 a game to 28 (NBA teams throw 19).",
	},
	{
		n: 1756,
		date: "2026-12-22",
		text: "Score bugs can show more of what the real local broadcasts do: fouls as strokes, the quarter in words, round timeout dots, and BONUS with its letters stacked.",
	},
	{
		n: 1755,
		date: "2026-12-22",
		text: "The 3D opening tip looks like it does on TV: one shot from the floor at the near sideline, with everybody round the circle, up with the ball and over to whoever wins it, then the game camera and the score bug.",
	},
	{
		n: 1754,
		date: "2026-12-22",
		text: "Live games on the league's clock play in 3D. Tap one and you get its biggest plays, each right as the clock gets to it, with more of them when it's close at the end, warm-ups at halftime, and the real finish. Everybody watching sees the same plays at the same time, and you can jump to another live game from the scores at the top. The 2D court shows until the 3D is ready.",
	},
	{
		n: 1753,
		date: "2026-12-22",
		text: "Drawn faces in a TV lead-in's starting lineups stand on their name plates now, instead of floating over them.",
	},
	{
		n: 1752,
		date: "2026-12-22",
		text: "3D games: a player's arms no longer go through the man next to him. Shoulder to shoulder on a box-out, a screen or a drive, his arm folds in front of him or rests along the other player, the way it does in a real game.",
	},
	{
		n: 1751,
		date: "2026-12-22",
		text: "The lead-in before a 3D game lists each team's starters the way TV does: guards first, the center last.",
	},
	{
		n: 1750,
		date: "2026-12-22",
		text: "In 3D games, big men now set most of the ball screens instead of guards, and they roll to the rim more often: 36 in 100 screens, up from 30 (the NBA does 50). A man who starts a roll goes all the way instead of stopping short.",
	},
	{
		n: 1749,
		date: "2026-12-22",
		text: "3D heads look human from every side, not ape-like. Skulls, jaws, necks, noses, mouths and chins are now laid out to real human measurements, and players still look like their drawn faces.",
	},
	{
		n: 1748,
		date: "2026-12-22",
		text: "Fast breaks are really fast now: after a steal or a defensive rebound, teams sometimes shoot within a few seconds, about as often as NBA teams do, mostly at the rim or from three. Scoring, pace and everybody's stats stay where they were. In the box score, lineups no longer lose some of their minutes and points after a substitution in the middle of a possession.",
	},
	{
		n: 1747,
		date: "2026-12-22",
		text: "3D games on phones are ready much sooner. Skip shows up once the first part of the game is built, not the whole game, and the rest is built behind the lead-in or while you watch.",
		quiet: true,
	},
	{
		n: 1746,
		date: "2026-12-22",
		text: "3D games come on like a TV broadcast, in one go: the city from the air, the matchup, the story cards, the title, then two team-color doors that open on the arena. Phones get their game ready behind it, and computers get the same lead-in. Skip shows up as soon as the game is ready and goes straight to the tip.",
	},
	{
		n: 1745,
		date: "2026-12-22",
		text: "3D games: teams throw it in close to the basket early in a play, only to pass it back out, about a third less often. Players also catch passes where they've had time to get to, and aren't sent off to set a screen just as the ball is coming to them.",
	},
	{
		n: 1744,
		date: "2026-12-22",
		text: "3D games: ball handlers bring the ball up the floor in the lanes NBA guards use, up either side as well as the middle, instead of straight up the middle every time. Guards come back for the throw-in, turn, and are on their way up the floor as they catch it.",
	},
	{
		n: 1743,
		date: "2026-12-22",
		text: "3D games play out exactly the same on every device. Before, an iPhone and a computer could show the same game with players in slightly different places, now and then a different-looking play.",
	},
	{
		n: 1742,
		date: "2026-12-22",
		text: "3D teammates without the ball get to their spot and settle there. Before, many ran on past where they were going and had to come back, or were still well off it when the ball was caught.",
	},
	{
		n: 1741,
		date: "2026-12-22",
		text: "3D games: both teams take off after a rebound or steal the way NBA teams do. The first players down the floor run wide to the corners or straight to the rim, big men trail the play, outlet passes come out sooner and are caught on the run, and defenders sprint back instead of jogging.",
	},
	{
		n: 1740,
		date: "2026-12-22",
		text: "3D press conferences look closer to real ones. Whoever is talking leans in with his arms on the table, uses his hands and looks around the room at the reporters, who watch whoever is speaking. For the photo, everyone lines up close and smiles at the cameras. The microphones, water bottles and tables are new, and the wall behind them is softly out of focus.",
	},
	{
		n: 1739,
		date: "2026-12-22",
		text: "3D games have alley-oops that are laid in, not only dunked: the man goes up with both hands over his head, catches the lob up by the rim and lays it in with one hand before he comes down. Expect one about every two games.",
	},
	{
		n: 1738,
		date: "2026-12-22",
		text: "The gear editor (Customize Player and Team Gear) is much quicker to use. The player stays on screen while you change his gear, the pieces are split into Top, Legs and Feet, and picking one zooms in on it. Auto now says what he's wearing, colors are picked from swatches, and there's a Save button right there.",
	},
	{
		n: 1737,
		date: "2026-12-22",
		text: "3D teams' offenses now differ from each other nearly as much as real NBA teams' do. Each team has its own share of ball screens, screens off the ball, handoffs and passes, and its own spacing. When a handoff is called, the ball is really handed over far more often, instead of turning into a pass.",
	},
	{
		n: 1736,
		date: "2026-12-22",
		text: "Live games on the Daily Schedule, a team's schedule and a playoff series page: press and hold one (or hover over it on a computer) for its box score so far, the same card as holding a live score at the top.",
	},
	{
		n: 1735,
		date: "2026-12-22",
		text: "The 3D hotel lobby and practice gym look like the real places. The lobby has wood walls, a polished striped floor, brass elevators, a front desk and loaded bell carts. The gym has a weight room and offices behind glass, baskets along the walls, and real folding chairs and coolers.",
	},
	{
		n: 1734,
		date: "2026-12-22",
		text: "3D pregame looks closer to TV. Players warming up stand at ease between shots, look around and watch the ball instead of standing stiff. The star in a close-up keeps his face to the camera to the end, and players aren't cut off by the injury report. The stands are still filling up, and the loose thread on sleeves and the torn-looking shirt hems are gone.",
	},
	{
		n: 1733,
		date: "2026-12-22",
		text: "Press and hold a live score at the top of the page (or hover over it on a computer) for that game's box score so far: the score by quarter, shooting, turnovers and rebounding, and each team's best players, updating as the game goes on. A tap still opens the game.",
	},
	{
		n: 1732,
		date: "2026-12-22",
		text: "3D players carry their weight more like real ones: they lean into their first steps, come up as they get going, and sit back upright to stop instead of staying bent over. Walking or running, their weight goes over the foot they're standing on.",
	},
	{
		n: 1731,
		date: "2026-12-22",
		text: "3D games: players no longer keep running one way and turning straight back. Defenders do it about a third less than before, close to how often NBA defenders do, and teammates away from the ball half as often.",
	},
	{
		n: 1730,
		date: "2026-12-22",
		text: "The game no longer crashes after being left open for a long time, like on the device in charge of simming. Every saved replay and college box score stayed in the device's memory until the page was loaded again. Now they leave it as soon as they're saved.",
	},
	{
		n: 1729,
		date: "2026-12-22",
		text: "3D games: the stripes along the bottom of the shorts now go all the way around each leg. They used to fade out toward the outside. It fixes every team at once, college and pro, in every era's shorts.",
	},
	{
		n: 1728,
		date: "2026-12-22",
		text: "3D games on phones are drawn much more plainly: flat drawn faces instead of 3D heads, and no reflections of the players in the floor. A game holds about a third less memory while you watch, so it should run smoother and close less. Computers look the same as before.",
	},
	{
		n: 1727,
		date: "2026-12-22",
		text: "Live game cards no longer show each team's chance to win. The spread on them is live instead: it starts at the pregame line and moves with the score and the clock.",
	},
	{
		n: 1726,
		date: "2026-12-22",
		text: "The bus, hotel, training room, war room, shootaround and gym scenes have more life in them. Players walk into the hotel, pick up a key and wait for the elevator, a hurt player gets his ankle taped, teammates talk across the bus aisle, and the general manager walks over to the board. The cameras in every scene now look for faces nobody and nothing is in front of.",
	},
	{
		n: 1725,
		date: "2026-12-22",
		text: "3D games on phones: getting a game ready takes less memory again, done in a way that can't leave it standing still.",
	},
	{
		n: 1724,
		date: "2026-12-22",
		text: "3D games on phones come up much sooner. A phone used to build the whole game before showing any of it. Now the picture comes up once the first part is built, and the rest is built while you watch.",
	},
	{
		n: 1723,
		date: "2026-12-22",
		text: "The boards in 3D arenas look like a real arena's. The scorer's table, the ribbons, the scoreboard and the panels on the baskets show whole logos and names in bold display lettering, with nothing cut off at the ends. Each sponsor has its own lettering, and the table stays on sponsors and the home team during play instead of flashing DEFENSE.",
	},
	{
		n: 1722,
		date: "2026-12-22",
		text: "3D players travel far less: a man catching it on the move gathers it in two steps, keeps his pivot foot down, puts his dribble down before the second step, and steps or hops into his shot the way NBA players do. In three whole games, moments that looked like a travel went from about 11% of the times a man had the ball to about 2%.",
	},
	{
		n: 1721,
		date: "2026-12-22",
		text: "In 3D games, the flat heads you see while the 3D heads load no longer have a black line round them, and they're lit by the arena like the players' bodies.",
	},
	{
		n: 1720,
		date: "2026-12-22",
		text: "The live scores at the top are small again: just both teams with their records, the score and the time left. Tap a game to watch it.",
	},
	{
		n: 1719,
		date: "2026-12-22",
		text: "3D games on phones: watching a game takes less of the phone's memory.",
	},
	{
		n: 1718,
		date: "2026-12-22",
		text: "3D games: screens away from the ball look like real ones. The man setting the screen gets to his spot, plants his feet and lets his teammate run his defender into him, where he used to keep sliding along with the defender. Players also slow down as a teammate's defender runs up on them, instead of jogging through him.",
	},
	{
		n: 1717,
		date: "2026-12-22",
		text: "3D games on phones: fixed getting a game ready standing still for 40 seconds.",
	},
	{
		n: 1716,
		date: "2026-12-22",
		text: "The 3D draft room while a team is on the clock is brought to life. The best players still on the board sit with their families and wait: hands locked, on the phone with an agent, laughing at a story, a parent's hand on a shoulder. The cameras stay on them, close up, and something else is going on each time they come back. Everybody sits at the right height with hands on the table, and the picture no longer goes black and starts over every minute.",
	},
	{
		n: 1715,
		date: "2026-12-22",
		text: "On phones, a 3D game's pregame graphics stay up until the arena is ready and fade straight into it, instead of a few seconds of black once the game is built.",
	},
	{
		n: 1714,
		date: "2026-12-22",
		text: "3D games: missed shots come off the rim more like the NBA's. More of them hang up by the rim or drop right under it, instead of nearly all popping out flat and long, so the ball is up for grabs a little longer. Also fixed a man who had just grabbed a rebound sometimes jumping a few feet to the spot he shoots from.",
	},
	{
		n: 1713,
		date: "2026-12-22",
		text: "3D alley-oops go up when NBA ones do: to a teammate coming in fast with the passer a good throw from the rim, much less often to a man already under the basket or with the passer right beside it. The passer also keeps his dribble going until he throws the lob.",
	},
	{
		n: 1712,
		date: "2026-12-22",
		text: "3D uniforms wear their real pattern all the way round. Pinstripes, side panels and bands run clean from the shoulders to the hem instead of smearing at the sides, and stay put as a player moves. Collars are trimmed all the way round the neck, and a V-neck no longer runs into the team's name.",
	},
	{
		n: 1711,
		date: "2026-12-22",
		text: "3D games: when a defender leaves his man to help on a drive, that man cuts in behind him to the rim, the way NBA players do, instead of standing or backing out. Teammates also crash the glass after shots at the rim, not only after jumpers.",
	},
	{
		n: 1710,
		date: "2026-12-22",
		text: "Numbers on 3D jerseys are the size they are in game photos, front and back, on every NBA and college team. They no longer run down to the waistband or over the words around them, and the Knicks', Celtics' and Thunder's back numbers are no longer small.",
	},
	{
		n: 1709,
		date: "2026-12-22",
		text: "The rooms in the 3D cutscenes look like the real places: the training room has its taping bench, padded tables and stocked fridge, the locker rooms have proper chairs, bags, shoes and clothes in the stalls, and the team bus and plane have real seats. On a computer, leather, wood and steel now shine like the real thing.",
	},
	{
		n: 1708,
		date: "2026-12-22",
		text: "A 3D highlight comes up on a phone in about half the time from the tap, with every player's face in from its first picture.",
	},
	{
		n: 1707,
		date: "2026-12-22",
		text: "Players and coaches in 3D scenes show how they feel, in their faces and how they carry themselves: glad or beaten after a game by how close it was and what was riding on it, worked up in a tight fourth quarter, quiet on the flight home after a loss, and nervous, stunned or in tears on draft night. No two take it quite alike.",
	},
	{
		n: 1706,
		date: "2026-12-22",
		text: "3D dribbling holds up from close by: a player's hand pushes the ball down, the ball falls and bounces back up as a real one does, and his hand meets it low and rides it up with his fingers on it, on every dribble, crossover, between the legs and behind the back. The ball no longer goes through his shoes, legs or shorts.",
	},
	{
		n: 1705,
		date: "2026-12-22",
		text: "3D games on phones: getting a game ready takes about 150 MB less memory at its fullest, so the page is less likely to reload before tip-off, and the game is ready a little sooner. Every game looks exactly the same.",
	},
	{
		n: 1704,
		date: "2026-12-22",
		text: "3D games: passes go around, over or under a defender instead of straight past his chest. The passer reaches the ball out to the open side and throws it from there with one hand, the teammate takes it on the side away from his man, and when neither side is open the ball goes up over the top.",
	},
	{
		n: 1703,
		date: "2026-12-22",
		text: "The LED boards in 3D arenas look lit up like on TV. The scorer's table, the ribbons and the scoreboard show their real colors instead of washed-out ones, and the table's board shines in the floor in front of it. Players' reflections are fainter on bare wood and still show in dark paint, as on a broadcast.",
	},
	{
		n: 1702,
		date: "2026-12-22",
		text: "3D players' knees go round each other instead of through, and their hands no longer jump from one place to another: a shooter's off hand comes down as he lands, a dribbler's arm stays with the ball on the run, and arms go up for a rebound or a contest only as fast as an arm can.",
	},
	{
		n: 1701,
		date: "2026-12-22",
		text: "3D comes up sooner again: every phone was working out the players' far-away bodies for itself before its first 3D picture, a second or two of waiting each time.",
	},
	{
		n: 1700,
		date: "2026-12-22",
		text: "Some 3D games took about half as long again to get ready, all because of one player who sat down for the rest of the game. They now get ready about a third sooner, and play out just the same.",
	},
	{
		n: 1699,
		date: "2026-12-22",
		text: "3D towels are towels again: one hung round a player's neck, on the bench or in the locker room, no longer bursts into huge white spikes.",
	},
	{
		n: 1698,
		date: "2026-12-22",
		text: "3D press conferences start sooner: about 2 seconds less waiting before the picture comes up.",
	},
	{
		n: 1697,
		date: "2026-12-22",
		text: "3D draft night: when a pick is called, his family really hug him, with arms round backs and eyes shut, a staff member hands him his new team's cap and he puts it on, and the commissioner shakes his hand and turns with him for the photo. Suits hang cleanly at the cuffs and the tables have soft cloths.",
	},
	{
		n: 1696,
		date: "2026-12-22",
		text: "3D games: the people in the courtside seats and at the scorer's table are real 3D people now, not flat pictures. They wear suits, hoodies, jerseys and team shirts, fold their arms, clap, get up for big plays and turn their heads to follow the ball. In close shots you can see their faces. Phones draw a simpler version of them.",
	},
	{
		n: 1695,
		date: "2026-12-22",
		text: "3D games: jerseys and shorts move like real cloth. Shorts swing, ride up a bent leg and hang back down as a player runs, cuts and jumps, the jersey gives with his body, and legs and hands no longer poke through his shorts when he makes a move. Phones hold a little less in memory than before.",
	},
	{
		n: 1694,
		date: "2026-12-22",
		text: "3D players run one way and turn straight back less often: a man in a screen, cut or drive now has his next spot picked from where the play takes him, and defenders following him double back less too.",
	},
	{
		n: 1693,
		date: "2026-12-22",
		text: "3D scenes away from the games are filmed like real TV: draft night, press conferences and Team Day (locker room, plane, bus, hotel, practice, shootaround and the rest). Faces sit where a cameraman would put them and heads aren't cut off by the edge, long shots cut to a close-up of somebody in the room, and the camera moves and settles like one held by a person. On draft night you now see the player's face as he meets the commissioner.",
	},
	{
		n: 1692,
		date: "2026-12-22",
		text: "3D games: called ball screens now happen. The ball handler waits for the teammate coming to screen for him instead of dribbling off, so you see more of them. The defender on the ball ducks under the screen against poor three-point shooters and fights over it against good ones, much as NBA defenders do.",
	},
	{
		n: 1691,
		date: "2026-12-22",
		text: "3D games: timeout huddles look alive. The coach draws on his board, looks up at one of his players and talks to him with his hands going, then goes back to the play. The five and the men stood round them look at him, at the board and at each other, nod along, and turn their heads the way people do. Close looks at a group are also lighter on phones.",
	},
	{
		n: 1690,
		date: "2026-12-22",
		text: "3D games: the crowd in the stands looks like a real one. Most fans come in their own clothes and jackets with some in team gear, they sit unevenly instead of in perfect rows, the light on them matches a real broadcast, and they are no longer cut in two at the lap by their own seat.",
	},
	{
		n: 1689,
		date: "2026-12-22",
		text: "3D games: before a pass, defenders get drawn off the man who is about to catch and shoot, the way it happens in the NBA, and stay closer to a man who will only move the ball on. A man in the corner is left alone with the ball less than half as often as before.",
	},
	{
		n: 1688,
		date: "2026-12-22",
		text: "3D games: a man who catches the ball near the basket and isn't shooting it moves it on sooner instead of standing there with it. The man who ends up shooting can now have the ball earlier in the play, pass it on and get it back.",
	},
	{
		n: 1687,
		date: "2026-12-22",
		text: "3D ball handlers switch hands about as often as NBA players do, all the way up the floor and right up to the shot or the pass. Before, a man bringing the ball up kept it in one hand nearly the whole way.",
	},
	{
		n: 1686,
		date: "2026-12-22",
		text: "3D games: at timeouts and between quarters the camera comes down to the huddle. The five sit on the team's real chairs, each in his own way: one has a drink, one wipes his face with a towel. The coach kneels in front of them drawing up a play on his board, with the rest of the team around them. Also, a game opened partway through no longer has empty benches.",
	},
	{
		n: 1685,
		date: "2026-12-22",
		text: "3D scenes away from the court are lit like real TV. Press conferences have a main light to one side with the other cheek in shadow, the bus and plane are lit from their windows, locker rooms from their own lamps, and the draft stage by its spotlights, so faces have real light and shadow in each place.",
	},
	{
		n: 1684,
		date: "2026-12-22",
		text: "3D games: a player who catches the ball on his way out to the arc, or passes while still moving, no longer backpedals with it. He stays turned to the side while his steps carry him, then squares up to the basket as he stops.",
	},
	{
		n: 1683,
		date: "2026-12-22",
		text: "Passes over the top of the defense in 3D games go up as high as NBA ones, about 2 feet over a close defender's head instead of skimming it, and players throw them on short passes too. The passer gets the ball up over his head before he lets it go, and a man who throws it in from out of bounds walks onto the floor instead of popping onto it.",
	},
	{
		n: 1682,
		date: "2026-12-22",
		text: "The city flyovers at the start of 3D games now match when the game is played. The sunset glows where the sun went down, trees turn red and gold in the fall and are bare in winter where it gets cold, snow stays on the ground for days and shows up at night, and offices empty out as it gets late. Leagues without the Real Calendar get the right time of year too.",
	},
	{
		n: 1681,
		date: "2026-12-22",
		text: "3D faces look like real people. Each player's own drawn face now sits on a real head, with a real brow, eye sockets, eyelids, cheekbones, lips and jaw, and a real nose and ears in the shapes he is drawn with. Beards run back along the whole jaw to the ear.",
	},
	{
		n: 1680,
		date: "2026-12-22",
		text: "Defenses in 3D games now guard ball screens their own team's way, taken from tracking of the 30 NBA teams of 2015-16. Some nearly always drop the big man back to protect the rim, others switch, trap the ball or step out on the handler, and both defenders in the play stick to the same plan.",
	},
	{
		n: 1679,
		date: "2026-12-21",
		text: "In 3D games, players who come off a screen away from the ball now get the pass much more often, like in the NBA: the man with the ball looks to them as they come open, and screens are set on the defender who is actually guarding them.",
	},
	{
		n: 1678,
		date: "2026-12-22",
		text: "Every city in the game now has its own flyover at the start of 3D games: 40 more around the world, with the Eiffel Tower, Tower Bridge, the Colosseum, the pyramids, Christ the Redeemer, the Sydney Opera House, Marina Bay, Tokyo Tower with Mount Fuji behind it and so on, down to McMurdo Station under Mount Erebus. A made-up team near one of the cities gets that city's.",
	},
	{
		n: 1677,
		date: "2026-12-22",
		text: "Live games are in team colors, with more on them. The live scores at the top show each team's record and top scorer, who's likely to win, and the TV network. On the schedules, a live game's card has the score by quarter, each team's leaders so far, the chance to win, runs, the biggest lead and lead changes.",
	},
	{
		n: 1676,
		date: "2026-12-22",
		text: "People in the 3D scenes (press conferences, draft night, the locker room, the plane, the hotel and the floor after the final horn) act like people. They look at whoever is talking and at each other, take turns speaking, nod, blink, breathe and shift their weight in their own time, and men asleep on the plane have their eyes shut.",
	},
	{
		n: 1675,
		date: "2026-12-22",
		text: "3D games: defenders away from the ball keep to their own man, standing between him, the ball and the basket the way NBA defenders do, instead of drifting off to the ball. They also run out harder at a man who catches it in the corner.",
	},
	{
		n: 1674,
		date: "2026-12-22",
		text: "3D players have longer legs and arms, closer to real pros, at the same height and with the same big heads. Their elbows no longer snap from one spot to another as they go from move to move, and photographers' shirts no longer end in a torn edge at the waist.",
	},
	{
		n: 1673,
		date: "2026-12-22",
		text: "Teammates in 3D games give the man with the ball room, as NBA players do: they clear out as a pass is on its way to him, and far fewer drift in to stand beside him while he holds it.",
	},
	{
		n: 1672,
		date: "2026-12-22",
		text: "3D teams run the floor after a rebound or a steal: everybody takes off as the ball is won, each at his own speed, the outlet pass hits the guard on the move, and a rebounder who brings it up himself goes as soon as he lands.",
	},
	{
		n: 1671,
		date: "2026-12-22",
		text: "3D games open the way TV does: before the tip the camera walks in through the men around the circle to the two jumpers, nose to nose, with the official holding the ball between them. In the starting lineups the camera goes in close on each player as his name is called, or sits low by the basket when all five are shown at once.",
	},
	{
		n: 1670,
		date: "2026-12-21",
		text: "3D games: the name under the player with the ball is now lettered like a TV broadcast, in place of the old pixel letters.",
	},
	{
		n: 1669,
		date: "2026-12-22",
		text: "3D games have a new camera: TV. It sits up at midcourt like a real broadcast's, turns and zooms with the play, and shows the players bigger. Pick it under the gear > Camera > Spot. The stands also take less work to draw with every camera.",
	},
	{
		n: 1668,
		date: "2026-12-21",
		text: "3D ball handlers use real dribble moves. They keep the ball in the hand away from their defender and switch hands more often, now between the legs and behind the back on the move, not only in front. With a defender on them they size him up with jabs, in-and-outs and hesitations, and better ball handlers do more of it.",
	},
	{
		n: 1667,
		date: "2026-12-22",
		text: "3D games: the man who gets a rebound boxes out first. He holds his man off until the miss gets to the rim, then goes up for the ball on the run instead of standing under it waiting.",
	},
	{
		n: 1666,
		date: "2026-12-22",
		text: "Real clock auto play: every game plays live from its tip time, at the same moment on everyone's device, and its result stays hidden everywhere until it ends. The night's live scores are at the top of the page: tap one to watch. A late game still going at midnight ET keeps playing after the day ends.",
	},
	{
		n: 1665,
		date: "2026-12-22",
		text: "3D games take less of a phone's memory while you watch, and the longer they go on.",
	},
	{
		n: 1664,
		date: "2026-12-22",
		text: "3D games: the media sitting in the back row at the scorer's table have their heads again in close shots. Seated people courtside now stand up straight in the picture, not leaning back into the wall behind them.",
	},
	{
		n: 1663,
		date: "2026-12-21",
		text: "33 more cities have their own flyover at the start of 3D games, so every city in the US and Canada now does: the Gateway Arch, the Space Needle with Mount Rainier behind it, the Las Vegas Strip, Pittsburgh's three rivers, Diamond Head, the Château Frontenac and so on. The NBA cities' own are better too, with more of their real domes, towers and antennas.",
	},
	{
		n: 1662,
		date: "2026-12-21",
		text: "Each team in 3D games now has its own style of offense, taken from tracking of the 30 NBA teams of 2015-16. Some run one ball screen after another, others run more cuts and screens away from the ball, and a team keeps its style from game to game.",
	},
	{
		n: 1661,
		date: "2026-12-21",
		text: "The baskets in 3D games are rebuilt to match real NBA ones: a curved steel arm, thicker padding, cables, a camera behind the glass, and steel, padding and glass that shine. The benches have real courtside chairs with the home team's logo on the back. It all takes less of a phone's memory than before.",
	},
	{
		n: 1660,
		date: "2026-12-21",
		text: "3D replays of a big jumper start close on the shooter, then cut to the rim as the ball drops (on phones, when the game is running at full detail). In every replay the players' feet now stay clear of the score at the bottom.",
	},
	{
		n: 1659,
		date: "2026-12-21",
		text: "Highlights and the Nightly Recap video show players with real 3D faces on computers instead of flat drawn ones. On phones, a recap's first play no longer sits behind its card for up to 15 seconds.",
	},
	{
		n: 1658,
		date: "2026-12-21",
		text: "Watching several 3D games in a row no longer fills up a phone's memory: each game's sounds are let go when you leave it, instead of staying until the page is reloaded.",
	},
	{
		n: 1657,
		date: "2026-12-21",
		text: "3D games stay sharp on an iPhone in Low Power Mode. The phone holds the screen to 30 frames a second then, and the game was taking that for a slow phone and blurring the picture, for days after.",
	},
	{
		n: 1656,
		date: "2026-12-21",
		text: "3D games: players without the ball walk like people instead of shuffling sideways across the floor. They step the way they're going and turn their head to watch the ball, and defenders backpedal when the ball is behind them.",
	},
	{
		n: 1655,
		date: "2026-12-21",
		text: "3D games: ball handlers use screens more like NBA players. They wait for the screen, then burst off it, and the faster they come off it the more they head for the rim.",
	},
	{
		n: 1654,
		date: "2026-12-21",
		text: "The game takes less memory on iPhones and iPads, on every page.",
	},
	{
		n: 1653,
		date: "2026-12-21",
		text: "3D players have new bodies, made from a sculpted athlete: real shoulders, arms, forearms, knees and calves, jerseys that hang off the chest, and shorts cut like real ones. Big men, wings and guards are built differently now, not one body scaled up and down. Referees, coaches and street clothes hang better too. It's a little lighter on phones than before.",
	},
	{
		n: 1652,
		date: "2026-12-21",
		text: "Box scores show just the date again, without the tip time.",
	},
	{
		n: 1651,
		date: "2026-12-21",
		text: "Every NBA city now has its own flyover at the start of 3D games: Boston's Zakim Bridge, Portland with Mount Hood behind it, the CN Tower, Chicago from the lake and so on, two shots for each. The rest of the game's cities are coming next.",
	},
	{
		n: 1650,
		date: "2026-12-21",
		text: "3D games are lit more like a real broadcast: the floor is bright all the way to the sidelines and the corners of the picture no longer go dark, jerseys look like cloth instead of clay, the crowd sits back in calmer colors, and the backs of players' heads no longer shine like bowling balls.",
	},
	{
		n: 1649,
		date: "2026-12-21",
		text: "The pregame lead-in to 3D games looks much better: the close-ups show players' faces as they catch and shoot, the floor and corner cameras find the men warming up instead of a back, and the opening look cranes down over the whole building with the scoreboard in it.",
	},
	{
		n: 1648,
		date: "2026-12-21",
		text: "3D games: shooters stand wide open in the corner far less. His man starts closing out while the pass is still in the air, and whoever is guarding the ball steps up to him instead of hanging back, as NBA defenders do.",
	},
	{
		n: 1647,
		date: "2026-12-21",
		text: "The end of a 3D game is shown the way TV does it: the camera cuts down to the floor for the winners celebrating around their guy, the losing side taking it in, players hugging and the two coaches meeting. When a team wins a series, the bench joins the same pile, and championship confetti falls as paper strips instead of squares. Phones get the close shots only when the game is running at full detail, and the interview after the game is lighter on them than before.",
	},
	{
		n: 1646,
		date: "2026-12-21",
		text: "3D games take less of a phone's memory again: the picture of the crowd is no longer kept twice.",
	},
	{
		n: 1645,
		date: "2026-12-21",
		text: "Draft night has a whole new hall: a real stage with an arch, light rigs and big screens, a green room full of tables and guests, stands full of people, and suits and dresses made of cloth. It takes half the memory it did on phones. Also fixed a bug that could turn 3D scenes and games black partway through in Chrome.",
	},
	{
		n: 1644,
		date: "2026-12-21",
		text: "3D games take less of a phone's memory, and no longer take more and more of it as the game goes on.",
	},
	{
		n: 1643,
		date: "2026-12-21",
		text: "3D games now open like a real broadcast, with a flyover of the city: its real streets, buildings, bridges and hills in 3D, in that month's weather, with the sun where it is at tip-off. San Francisco, New York and Denver are first. More cities are coming. Tap Skip to go straight to the pregame show.",
	},
	{
		n: 1642,
		date: "2026-12-21",
		text: "3D games look more like a real broadcast: a real hardwood floor with its own boards and the arena lights shining in it, softer shadows at the players' feet, reflections that look like light on a polished floor, smooth stripes and trim on the uniforms, and stands that fade into the distance. It takes no more of your phone's memory or speed.",
	},
	{
		n: 1641,
		date: "2026-12-21",
		text: "3D games: when a jumper goes up, defenders now find their own man and box him out on the way to the glass, the way NBA teams do. The man who gets the rebound holds his box-out until the ball comes off the rim, then goes and gets it.",
	},
	{
		n: 1640,
		date: "2026-12-21",
		text: "3D games: a player dribbling back out turns his body side on and pushes off in wide steps, watching his man, the way real guards do. No more walking backward square to the basket.",
	},
	{
		n: 1639,
		date: "2026-12-21",
		text: "3D defenses rotate behind the help: when a defender leaves his man to stop a drive, the nearest teammate slides over to the man left open, and defenders start back to their own man just before the pass comes out, as NBA teams do. Kick-out threes are a little less wide open.",
	},
	{
		n: 1638,
		date: "2026-12-21",
		text: "Press conferences look much closer to real ones: players hold up their new jersey by its shoulders and it hangs like cloth, everyone stands shoulder to shoulder in front of the backdrop, the cameras are closer and at eye level, whoever isn't talking looks at whoever is, and everybody's face is 3D from the first shot. They're lighter on phones too.",
	},
	{
		n: 1637,
		date: "2026-12-21",
		text: "3D games are lighter on phones: the baskets, scorer's table, courtside seats and photographers are only drawn where the camera is looking, and with less detail when they're too small to see it. Everything looks the same.",
	},
	{
		n: 1636,
		date: "2026-12-21",
		text: "3D games: screens away from the ball look more like real ones. The screener gets to his spot in the defender's way, and his teammate comes off him on the run, close by his shoulder.",
	},
	{
		n: 1635,
		date: "2026-12-21",
		text: "Players in real-players leagues without player photos are no longer black silhouettes in 3D games: they have faces and skin like everybody else, and get their draft night and press conference scenes too.",
	},
	{
		n: 1634,
		date: "2026-12-21",
		text: "Auto play has a Real clock (on the Auto Play page). Instead of a countdown, the top of the screen shows the league's time, from 5 PM ET (or the day's first tip) to midnight. Each game sims when it tips off, the day ends at midnight, and everyone in the league sees the same clock. Turn off Sim my games at tip there to keep playing your own games whenever you like before midnight.",
	},
	{
		n: 1633,
		date: "2026-12-21",
		text: "College games being played live stay hidden till they end too: school schedules, Daily Schedule, standings, Top 25, power rankings, bracketology, team and player stats and award races all wait for the final, just like on the pro side.",
	},
	{
		n: 1632,
		date: "2026-12-21",
		text: "The Nightly Recap is now its story: the night's scores in team colors, tap to open. Each game is a 30-second reel (replays only of game-winning shots), with the spread, over/under, network, score by quarter and attendance under the score, plus each team's best lines. The full recap video is still there: the pop-out button at the top of the story.",
	},
	{
		n: 1631,
		date: "2026-12-21",
		text: "3D scenes set in a room (press conferences, the practice gym, the locker room, the team plane) use less of your phone's memory, press conferences about a third less: the arena is no longer built behind them.",
	},
	{
		n: 1630,
		date: "2026-12-21",
		text: "3D games start smoother on phones: players in their shooting shirts, in warm-ups and on the bench, take far less work to draw when they're far from the camera.",
	},
	{
		n: 1629,
		date: "2026-12-21",
		text: "The game takes up less of your phone's memory on every page, which leaves more room for 3D games. Nothing looks different.",
	},
	{
		n: 1628,
		date: "2026-12-21",
		text: "A game that's still being played live no longer gives itself away anywhere: advanced stats (PER, BPM, win shares and the rest), career lines on Draft History, Countries, Colleges and Relatives, award race odds, playoff bracket records, Team Records, strength of schedule, lineups, the schedule editor and pop-up notifications all wait until the game ends, just like scores and standings already did.",
	},
	{
		n: 1627,
		date: "2026-12-21",
		text: "A player who has already played today doesn't play again that day for a team he's traded to (a game watched live, then a trade before the rest of the day). He's in his new team's lineup from the next day.",
	},
	{
		n: 1626,
		date: "2026-12-21",
		text: "3D game sound: the crowd no longer loops (it used to repeat itself every few seconds) and now comes from all around you. It's fuller and brighter, like a TV broadcast, and sounds from the far end of the floor are a little duller. The fans now react to steals, calls both ways, shot clock violations, and home threes that miss or rattle out. Whistles vary more, and the horn always goes when the clock hits zero at the end of a quarter.",
	},
	{
		n: 1625,
		date: "2026-12-21",
		text: "Faces on the Daily Schedule stories (and anywhere else a face first loads on a tab you're not looking at) no longer come out with squashed eyes and a missing nose or mouth. They're drawn properly once the tab is shown.",
	},
	{
		n: 1624,
		date: "2026-12-21",
		text: "Every game now has a tip time, like the NBA's: 7:00 or 7:30 PM in the home team's own city, Sunday games earlier with some in the afternoon, national TV games in their network's 7:30 and 10:00 PM ET slots, and Christmas and playoff weekends spread through the day. You'll see it on the Daily Schedule (games now in tip order), team schedules and box scores.",
	},
	{
		n: 1623,
		date: "2026-12-21",
		text: "Nightly Recap story: the highlights always show their whole picture now, score bug included. The box score under them shows as many players as fit below it.",
	},
	{
		n: 1622,
		date: "2026-12-21",
		text: "3D post-ups set up where NBA ones do: a man who catches it to post up now slows and backs in like NBA players instead of walking on in under the basket, and passes go in to men sealing their defender. More post-ups start out at 11-16 feet, fewer deep ones get doubled, and teammates crowd the ball a little less.",
	},
	{
		n: 1621,
		date: "2026-12-21",
		text: "Nightly Recap story: each game now plays about a minute of its best highlights instead of one play, and shows a compact box score under it with each team's top five players (points, rebounds, assists, steals, blocks, FG and 3P).",
	},
	{
		n: 1620,
		date: "2026-12-21",
		text: "3D games: a missed shot that gets tipped off someone's fingertips no longer zips sideways through the air to the rebounder. It pops off his hand at the pace a real tap does, so it drops to the man who grabs it instead of bending to him like a pass.",
	},
	{
		n: 1619,
		date: "2026-12-21",
		text: "3D games: a player who is going to take it to the rim himself no longer catches it right under the basket seconds early and then runs a big loop out to the arc and back before he shoots. He gets it out on the floor like NBA players do and goes in from there.",
	},
	{
		n: 1618,
		date: "2026-12-21",
		text: "The Nightly Recap story has its own spot now, under the recap video (tap Story). It has a new look too: each game's final on its team-color card like the Daily Schedule's, the headline, the play of the game, and each side's best player on a bar in his team's colors. Top performers get the same bars.",
	},
	{
		n: 1617,
		date: "2026-12-21",
		text: "3D screens: the defender on the ball now decides whether to go over or under a screen as it comes, from who has the ball and where he stands. Against good shooters he fights over the top; against poor shooters he ducks under, like NBA defenders - and when the screener comes at him from above he no longer tries to go over and ends up under it anyway.",
	},
	{
		n: 1616,
		date: "2026-12-21",
		text: "Player quick looks: his face now shrinks to fit the colored band when it's short, so you see all of him standing on its bottom edge instead of a head cut off at the shoulders. The card stays the same size.",
	},
	{
		n: 1615,
		date: "2026-12-21",
		text: "Your own team's players no longer have the bottom of their faces cut off (no shoulders or jersey) where their names are highlighted and run onto a second line, like on Season Preview.",
	},
	{
		n: 1614,
		date: "2026-12-21",
		text: "Trading Block: \"Traded away\" now sits small just left of Total in the table's bottom row, on phones too, without changing the table. In its breakdown, players traded before today now show what each one added too: his share of that season's total, worked out from how good he was when he was traded (shown in italics).",
	},
	{
		n: 1613,
		date: "2026-12-21",
		text: 'Trading Block: "Traded away" now sits in the Total row beside the contract total, so you can check players on and off and watch it change. The breakdown it opens is one compact table: each player traded away with his position and ovr when he was traded, who he went to, and what he added.',
	},
	{
		n: 1612,
		date: "2026-12-21",
		text: "Trade, Trading Block and Saved Trades now show \"Traded away\": how many players your team has traded away lately, as your players' mood counts it, and where the deal on screen would take it (players start to mind above 5). The list icon next to it breaks it down season by season and player by player, with the mood hit. Trades made before today count in each season's total but aren't listed player by player.",
	},
	{
		n: 1611,
		date: "2026-12-21",
		text: "3D screens: the screener no longer walks up and freezes beside the defender. He keeps stepping into the defender's hip as he sets it, like NBA screeners do, and the ball handler now speeds up into the screen as he sees it coming, even on screens nobody called and when he is the one who'll shoot, so he comes off it quicker instead of arriving late.",
	},
	{
		n: 1610,
		date: "2026-12-21",
		text: "3D games: a player who grabs an offensive rebound now moves the ball on about as quickly as NBA players do, instead of standing under the rim holding it for three seconds while defenders crowd round him.",
	},
	{
		n: 1609,
		date: "2026-12-21",
		text: "Draft History: the At Draft ratings of players drafted out of college are now their ratings when they were drafted, not their ratings from when they first got to school. Leagues already played are fixed the next time they load.",
	},
	{
		n: 1608,
		date: "2026-12-21",
		text: "3D games: help defenders give a player posting up or standing with the ball more room, like NBA help does, instead of sagging in on him. A helper the play has drawn in too close now drifts back out to where NBA help would be, at an NBA pace, so post-ups get doubled less often and the other defenders stay closer to their own men.",
	},
	{
		n: 1607,
		date: "2026-12-21",
		text: "3D screens now look and work like the NBA's. The screener walks into his spot on the defender's hip and is set, facing him, as the defender arrives (not after the handler is gone), defenders run into him, and he comes off it once the man he screened for is past. Defenders choose to go over or under from the handler's three-point shooting, as NBA defenses do, and go under about as often as they do; off-ball screens show up as screens too.",
	},
	{
		n: 1606,
		date: "2026-12-21",
		text: "Broadcast lead-ins now put up story cards from your league before tip: the tale of the tape with league ranks, the season series and all-time record, the injury report, each team's leaders and their last five games. Each broadcast shows them in its own look.",
	},
	{
		n: 1605,
		date: "2026-12-21",
		text: "Player pages: turning on Include college for a player with no pro games yet no longer jumps his stat tables to Playoffs. They open on Regular Season, like everyone else's.",
	},
	{
		n: 1604,
		date: "2026-12-21",
		text: "3D games on phones hold less memory as they come up: the men's faces no longer pile up half-made (about 20 MB at once) while they wait to be drawn, and the floor's pictures are let go once they're painted on.",
	},
	{
		n: 1603,
		date: "2026-12-21",
		text: "3D heads on phones: no more half the men in 3D heads and half in drawn faces. The players, officials and coaches all switch to 3D heads together once the last of them is ready, and phones now make them at every detail level. Each 3D head is also kept on your device once it's made, so the next game with the same men has them in seconds instead of a minute.",
	},
	{
		n: 1602,
		date: "2026-12-21",
		text: 'Shared leagues: Force full resync could stop partway through with "Catching up" stuck and errors in the sync log. It now goes all the way through, and a device stuck like that finishes once you press Force full resync again.',
	},
	{
		n: 1601,
		date: "2026-12-21",
		text: 'Shared leagues: if the device running a ready-up step (a free agency day, a pick) is put away or stops answering, another device now takes the step over in about a minute and a half, instead of everyone sitting on "Simming..." for up to 10 minutes. A slow step on a device that is still open is never taken away. And a step is only saved on your device once the league has it, so refreshing in the middle of a day can no longer put you a day behind or play the same day twice.',
	},
	{
		n: 1600,
		date: "2026-12-21",
		text: "With Team Info, Hawks games on the Hawks' own broadcast (Atlanta News First) now have its pregame graphics: the matchup bar with each team's logo, name and record and the arena under it, then the Starting Lineup board with both starting fives side by side, row by row from the guards to the center.",
	},
	{
		n: 1599,
		date: "2026-12-21",
		text: "Coarse Ratings: an undrafted free agent's exact draft-class ratings now show on every page (Free Agents, rosters, contract talks, lists), not just on his player page and hover card. And in a list sorted by a rating, anyone shown exact (him, a player once on your team, a retired player) sits in alphabetical order among the players showing his tens digit, so the order gives nothing away.",
	},
	{
		n: 1598,
		date: "2026-12-21",
		text: "With Team Info, NBC and Peacock games now have NBC's own pregame graphics: the matchup bar with each team's logo on its plate, the records and places (\"21-5 1st in West\"), the show's title and the arena, then the road team's starters one card at a time as each is introduced, and the home team's starting five on one strip with the man being introduced lit up. Broadcasts can now introduce starters one at a time.",
	},
	{
		n: 1597,
		date: "2026-12-21",
		text: "Shared leagues: if your device ever shows a different day or roster than your league mates', Multiplayer Sync > Force full resync now fixes it. It re-applies the league's recent changes from the cloud onto your device. It used to say there was nothing to restore from.",
	},
	{
		n: 1596,
		date: "2026-12-21",
		text: 'Shared leagues: if your phone is in the middle of a ready-up step (a free agency day, a pick) and you close the app and open it again, it picks the step straight back up. The whole league used to sit on "Simming..." for up to 10 minutes.',
	},
	{
		n: 1595,
		date: "2026-12-21",
		text: "3D games: defenders off the ball no longer chase every dribble. Helpers now drift from where they are like NBA help does, instead of running to a new spot every moment, so the defense looks calmer and more natural while still helping the same amount.",
	},
	{
		n: 1594,
		date: "2026-12-21",
		text: "With Team Info, ESPN and ABC games now have ESPN's own pregame graphics: the NBA Courtside matchup bar, with each team's logo drawn as line art across its color, the records and the arena, and each team's Starting Lineup on its own full screen, five big cards with the number and name under each man.",
	},
	{
		n: 1593,
		date: "2026-12-21",
		text: "With Team Info, Prime Video games now have Prime's own pregame graphics: the Tip-Off bar with both teams and the arena, and Starting Lineups with both teams' fives on one screen. A broadcast can now show both starting fives together instead of one team at a time.",
	},
	{
		n: 1592,
		date: "2026-12-21",
		text: "3D games: a player who catches the ball on the run carries his speed into his drive, and slows down properly when he catches and goes back the other way. Pull-up jumpers slow down more smoothly over the last dribble, and defenders closing out time it to when the shooter actually jumps.",
	},
	{
		n: 1591,
		date: "2026-12-21",
		text: "Watching a 3D game on a phone: while the game builds, the broadcast's pregame plays instead of a plain loading line. It shows the open, the matchup with records and the arena, each team's key man's season line and both starting fives, round and round until the game is ready. Then the 3D picks up on the first look at the arena and goes to the tip without repeating them. With Team Info, a team's own broadcast can have its own pregame graphics, starting with NBC Sports Boston for Celtics games, and the matchup bar names each team's arena.",
	},
	{
		n: 1590,
		date: "2026-12-21",
		text: "3D games: a player holding the ball without dribbling no longer stands straight up with it clutched to his chest. Facing the basket, he sits down in a triple threat with the ball on his hip, and with his defender up on him he works him with jab steps, rip-throughs and pump fakes. Far out or turned away from the basket, he still stands taller with it.",
	},
	{
		n: 1589,
		date: "2026-12-21",
		text: "3D games: hair on players seen from a distance (the bench, the broadcast camera) no longer looks patchy with skin showing through. Cornrows were the worst, showing stripes of bare scalp; they now look like cornrows at any distance, and short and curly hair is smoother too.",
	},
	{
		n: 1588,
		date: "2026-12-21",
		text: "3D games: players who miss a corner three now catch it and shoot like real NBA corner shooters, instead of getting it out top and dribbling hard down into the corner first. Those last-second runs into the corner happen about 40% less often than before.",
	},
	{
		n: 1587,
		date: "2026-12-21",
		text: 'Shared leagues: the ready-up button shows up right away after opening the app or coming back to it, instead of sometimes staying missing on phones. When a trade takes back someone\'s ready ("Unready if a trade is made"), the ready-up list says "Unreadied by trade" and they get the "Everyone\'s ready but you" push right then, saying a trade took back their ready. That push and "You\'re on the clock" now come from whichever league mate\'s device is open, once, instead of waiting on one particular phone.',
	},
	{
		n: 1586,
		date: "2026-12-21",
		text: "New league setting, Re-sign Only At Asked Years (League Settings, Contracts): when it's on, a player you re-sign can only sign for the number of years he asks for. It's off unless a league turns it on.",
	},
	{
		n: 1585,
		date: "2026-12-21",
		text: 'Pressing Sim while a sim is already running, or when a sync problem stops a sim, now shows the message saying why instead of a "Saved event must include pids or tids" error.',
	},
	{
		n: 1584,
		date: "2026-12-21",
		text: "College: sim days with college games are fast again. For the last few days the helper that plays college games alongside the pro day was failing to start, so every college night waited about 10 seconds for it before playing its games anyway. It works again, and if it ever breaks again, college nights won't keep waiting for it.",
	},
	{
		n: 1583,
		date: "2026-12-21",
		text: "Daily progs: when a long injury costs a player ratings mid-season, his season now opens into its months in order in the ratings table. The months before the injury sit above his pre-injury row and the months after it sit between that row and his injured row, so the history no longer runs past the injury and then jumps back.",
	},
	{
		n: 1582,
		date: "2026-12-21",
		text: 'College: with the real School Info file, a school\'s seasons now use the real tournament round names, like "made Sweet 16", "made Elite Eight", "made Final Four" and "made NCAA Tournament", on Team History and everywhere else a season\'s run is shown.',
	},
	{
		n: 1581,
		date: "2026-12-21",
		text: 'Shared leagues: the Ready menu has a new box, "Unready if a trade is made". With it checked, any trade a person makes (CPU teams trading with each other don\'t count) takes your ready back, so nothing moves on until you ready up again. Works in the draft and at every other ready-up. Each device keeps its own setting.',
	},
	{
		n: 1580,
		date: "2026-12-21",
		text: "3D games: a big man who has just set a ball screen is no longer sent straight back out to set another one before he can roll, and the tallest man on the floor now rolls to the rim as often as NBA bigs do, even in small lineups. Screeners roll more and the third defender helps less often, closer to real NBA games.",
	},
	{
		n: 1579,
		date: "2026-12-20",
		text: "3D games: the ball handler now comes into a ball screen and off it at real NBA speed instead of strolling past it, so he gets by the screen more often and the screener rolls more and pops less. A big man who gets the next pass still sets his screen first. Also fixed a shooter still dribbling as he went up into a pump dunk.",
	},
	{
		n: 1578,
		date: "2026-12-20",
		text: "Coarse Ratings: sorting by Ovr, Pot or any rating no longer puts a player with a very low exact rating (like an 8 Ovr draft prospect) at the top, as if it were an 80. Fixed on every table.",
	},
	{
		n: 1577,
		date: "2026-12-20",
		text: "The team quick look (hover or hold a team link) now shows each player's age on phones too. To make room, PER is left off on phones; it's still there on desktop.",
	},
	{
		n: 1576,
		date: "2026-12-20",
		text: 'Players who came up through college now show their school by name, not its nickname: "from Georgia" instead of "from Bulldogs" in draft pick alerts, the draft broadcast, player pages, Colleges, trading cards and exported draft classes. Two made-up schools in the same town keep their nicknames so you can tell them apart.',
	},
	{
		n: 1575,
		date: "2026-12-20",
		text: "Season in Review and the Nightly Recap's Story have a new look that matches the rest of the game: plain headings and stat tables on your light or dark theme, with faces on their team colors and team logos. Same slides and 3D plays as before.",
	},
	{
		n: 1574,
		date: "2026-12-20",
		text: "Coarse Ratings: seasons you saw exact while a player was on your team now stay exact on every page, not just his player page. That includes Trade Summary (draft picks too, once they're players), Draft History, Player Ratings and Advanced Search. A trading card now shows its ratings whenever his page shows that season exact. Peak rating columns pick the best season by what's shown, so an exact 54 no longer beats a 6.",
	},
	{
		n: 1573,
		date: "2026-12-20",
		text: "Draft prospects who played college basketball now wear their last school's jersey on their face picture, instead of their country's colors.",
	},
	{
		n: 1572,
		date: "2026-12-20",
		text: "Stories (Season in Review, the Nightly Recap's Story): a tap on a 3D play now moves the story on like a tap anywhere else, so a slide with a play no longer gets stuck. The play's own buttons still work.",
	},
	{
		n: 1571,
		date: "2026-12-20",
		text: "The Nightly Recap has a Story button: the night's games as slides you tap through, like the Season in Review. Each game gets a slide with its final score, its headline, its play of the game in 3D, and each team's best player, then the night's top performers.",
	},
	{
		n: 1570,
		date: "2026-12-20",
		text: "Season in Review (the button on Season Summary) tells a lot more of the year: the champions' run round by round, the title game's biggest play in 3D, who finished behind each award winner in the voting, the best and worst records and who rose or fell since last season, the playoffs' sweeps, upsets and series that went the distance, six stat leaders, the best single games, the longest winning and losing streaks, the biggest win and the highest-scoring game, the top rookies, the breakouts, the biggest trades and signings, the injuries that cost the most, a countdown of the plays of the year in 3D, and the Hall of Fame class. Each season now keeps its best plays for this, starting with this past week's games.",
	},
	{
		n: 1569,
		date: "2026-12-20",
		text: "3D on phones: when a phone runs low on memory mid-game and drops to the plainest detail, it now only lets go of things. Before, it painted a second, plainer crowd next to the one it already had, so dropping down used more memory than staying up, and the phone kept running low for the rest of the game. Each new game also no longer loads crowd pictures it won't use at the start.",
	},
	{
		n: 1568,
		date: "2026-12-20",
		text: "A college player's quick look (hover or hold his name) shows his class up top with his number, position and school, instead of on a line of its own, and its colored top is shorter, with his face up beside his name.",
	},
	{
		n: 1567,
		date: "2026-12-20",
		text: "3D games: ball screens now actually screen. The man guarding the ball handler gets knocked off his line by the screen and trails, the way NBA defenders do, instead of staying square in front of him. Help defenders on the far side also stay out with their own men like NBA help, instead of all sinking toward the ball, so handlers get by the screen more often.",
	},
	{
		n: 1566,
		date: "2026-12-20",
		text: '3D games build faster. Each part of a game now starts building as soon as the part before it is laid out, on a second builder, instead of waiting for that whole part to finish. On phones, "Building the game" now uses two builders (one again if the phone runs low on memory) and takes about a quarter to a third less time; computers use up to four. The game itself is exactly the same.',
	},
	{
		n: 1565,
		date: "2026-12-20",
		text: "3D games: help defense now comes off the man the ball is about to go to, the way NBA help does, so the pass goes where the help left and that shooter is open. Ball handlers drive in before kicking it out to a shooter, as NBA passers do, and players no longer zoom back into place after holding the ball a long time.",
	},
	{
		n: 1564,
		date: "2026-12-20",
		text: "3D on phones: every phone now builds the whole game first and starts it at the plainest detail, every game. It only steps up to finer detail during that game, once it has shown it has the room, and nothing carries over to the next game, so one bad moment no longer holds a phone back for a week. The plainest detail is also lighter now (about a quarter less memory), and new 3D heads come in one at a time instead of all at once.",
	},
	{
		n: 1563,
		date: "2026-12-20",
		text: "3D on phones: if a phone runs out of memory or reloads at some level of 3D detail, it now remembers that for a week. Its games start at the level below that one, the plainest if that's all it can hold, and never climb back up to the one it couldn't handle. Before, it went back up during every game and could run out again.",
	},
	{
		n: 1562,
		date: "2026-12-20",
		text: "3D on phones: a phone that has run out of memory in a 3D game (Safari reloading the page, or the game running short) now builds the whole game first, showing how far along it is, and then plays it with nothing heavy running beside it. That takes about a minute before the game starts. Other phones still start right away.",
	},
	{
		n: 1561,
		date: "2026-12-19",
		text: "3D games: drives to the basket keep their speed through turns and cuts instead of slowing at each one, and a player pulling up for a jumper off the dribble slows down over his last dribbles rather than all at once. Defenders closing out on a shooter who drifts or steps back now follow him without running into him.",
	},
	{
		n: 1560,
		date: "2026-12-19",
		text: "On a phone, the Traditional box score now shows each player's game score (GmSc) right after his minutes. It was only in the Advanced view before.",
	},
	{
		n: 1559,
		date: "2026-12-19",
		text: "3D on phones: when the graphics card can't keep up with the finest detail (frames coming in late, and a smaller picture no faster), the game now steps its detail down one notch instead of drawing the rest of the game late. If that makes it smooth, your phone remembers and stays a notch lower for the next few days; if not, it goes back up. Also, when Safari shuts down the game's background worker, the 3D log now says what it was in the middle of.",
	},
	{
		n: 1558,
		date: "2026-12-19",
		text: "3D on phones: the first 3D picture opened on a page (a play's clip, a game, the Nightly Recap) is now let go of when you leave it. It used to stay whole in memory for as long as the page was up, so every 3D game after it started with two arenas' worth of pictures held, and Safari could reload the page a few seconds into the game. Now a game started after another starts as light as on a freshly loaded page.",
	},
	{
		n: 1557,
		date: "2026-12-19",
		text: "Roster composition ranks every team on its exact ratings again, even with Coarse Ratings on. The Exact ratings switch put your team's full numbers up against everyone else's tens digit, so your team ranked 1st at everything, and with it off most of the league tied. Now the ranks are the same either way, and only the players' numbers shown follow the switch.",
	},
	{
		n: 1556,
		date: "2026-12-19",
		text: "3D heads are much lighter to draw, so games with them should run smoother. A head only a few pixels tall, as most are from the broadcast camera, is now drawn with less than half the detail it had (its hair, ears, eyes, brows and beard all simpler), which you can't see at that size. Close-ups and replays keep every detail. Each head's settings also go to the graphics card in one go instead of dozens of separate steps. In our test the heads' share of each frame's drawing fell by more than half.",
	},
	{
		n: 1555,
		date: "2026-12-18",
		text: "3D on phones: a game you leave is now let go of. Since Dec 17, a game you'd watched stayed whole in the phone's memory (its arena, pictures and players' heads) until the next 3D game came up, so starting the Nightly Recap right after a game could make Safari reload the page. The game's built copy is let go too once it's saved on your device, and opening the game again reads it back from there.",
	},
	{
		n: 1554,
		date: "2026-12-18",
		text: "Smart CPU GMs now read players right with Daily Progs on. They used to read every player as if his year of progs were already over, so on opening night a 20-year-old was read about 3 points short in every season ahead (and sold cheap) and a 32-year-old about 3 points over. Now they play out the rest of each player's year first, and read this season's playoffs as players will be by then. Leagues with Daily Progs off are unchanged.",
	},
	{
		n: 1553,
		date: "2026-12-18",
		text: "3D dunks carry on through: a dunker coming in fast no longer hangs up under the glass after the slam. He drops through and lands about half a second after it (it was nearly a full second), still moving, and runs on past the rim the way NBA dunkers do. Dunkers coming in from the side were held back the most. Two-hand dunks from the side no longer stop dead in the air at the slam either.",
	},
	{
		n: 1552,
		date: "2026-12-18",
		text: 'Daily progs: the "since opening night" switch under Overall is gone. The top of the player page and everywhere else show the plain change since last season again. Instead, tap the arrow by a year in a player\'s ratings table to see how he got there: his ratings on opening night and at the end of each month, then tap a month for its weeks and a week for the days his ratings moved. A number that moved since the row above is green or red. With Real Calendar off, the season is split into stretches of days ("Days 1-16") instead of months, and the playoffs open by round. With Coarse Ratings, the rows show the tens digit, as you\'d have seen them. Every season he plays is kept until he retires. Seasons already under way start from today.',
	},
	{
		n: 1551,
		date: "2026-12-18",
		text: "With college on, the top bar's date now follows the Pro/College switch. On the All-Star break the pro side shows Sunday's All-Star Game as today, while the college side shows Friday's and Saturday's college games until they're played. Before, the pro side showed Friday too.",
		quiet: true,
	},
	{
		n: 1550,
		date: "2026-12-18",
		text: "3D: who brings the ball up now also depends on how long the half court part of the trip lasts, as in NBA tracking. On longer half courts, the player who brings it up keeps it all the way to his own shot on 5% of trips (was 10%, NBA 5%), and there are fewer long holds and fewer long dribbles back out to reset.",
	},
	{
		n: 1549,
		date: "2026-12-18",
		text: "Coarse Ratings with \"Your team exempt\": once you've seen a player's exact ratings, they stay seen. A player who was on your team keeps his exact ratings for every season through the one he left in, his years before he joined you too, on his page, your old rosters and everywhere else. Seasons after he left are back on the tens digit unless he returns. (With daily progs on, a season he left partway through goes back to the tens digit, since it kept changing after he left.)",
	},
	{
		n: 1548,
		date: "2026-12-18",
		text: "3D games on phones: when a night's results come in, your phone now builds your own team's game ahead first, then a game you're asked to watch. In a shared league it used to start with whichever league mate's game came first, so the game you opened often had nothing built yet. And the phone no longer builds a game while the 3D page is still starting up: it waits until the picture is up and running smoothly, and pauses any build already under way until then. Starting both at once is when some iPhones closed the page.",
	},
	{
		n: 1547,
		date: "2026-12-18",
		text: "3D dunks attack the rim: a dunker now goes up on the side of the rim he comes from and flies straight in at it, facing it, instead of running across the front of the rim and dunking one-handed side on. Two-hand dunks hold the ball in both hands. Show dunks (tomahawks, windmills, cocked-back dunks) only come when he has the floor to himself; with a defender on him he just puts it in, one hand or two.",
	},
	{
		n: 1546,
		date: "2026-12-18",
		text: 'Coarse Ratings has two new options in League Settings. "Your team exempt" shows your own team\'s players with their exact ratings while everyone else stays on the tens digit. In a shared league, each person sees only their own team that way. Under it, "Only while connected" limits that to when the league is connected to the cloud, so a copy of the league, or the league opened offline, shows the tens digit for everyone. To share a screenshot without giving your ratings away, turn off "Exact ratings" in the roster composition popup (on that device only).',
	},
	{
		n: 1545,
		date: "2026-12-18",
		text: "Daily progs now run in a new league's first season too. Before, nothing moved until the next preseason. The ratings players have when the league is made count as their opening night, and the rest of the year's progs play out day by day through the Finals. A league that starts later in the season keeps the ratings it starts with too, and only the rest of the year is still to come. School players get the same when the college level begins.",
	},
	{
		n: 1544,
		date: "2026-12-18",
		text: "3D games on phones: Key Plays and whole games no longer stop so long waiting for the next part of the game to be built. When a phone was short on memory, each new part was built by a fresh builder that first went back through the whole game from the opening tip, so parts took longer and longer as the game went on. Now each builder hands on exactly where it left off and the next one carries on from there: second-half parts build in about a third to half the time, and the game comes out exactly the same.",
	},
	{
		n: 1543,
		date: "2026-12-18",
		text: "3D: on a quick trip up the floor, the player who brings it up and will score it himself now keeps it and goes, instead of giving it up and getting it back. On a quick basket off a pass, he passes straight to the scorer, and who brings it up follows how quick the trip is. On quick trips, the man who brings it up now shoots it himself 35% of the time (was 27%; NBA 50%) and there are fewer passes, closer to NBA play.",
	},
	{
		n: 1542,
		date: "2026-12-18",
		text: 'Daily progs: a player\'s page can now show every rating\'s change since opening night, not just Overall and Potential. Tap "since opening night" under Overall to switch every change on his ratings to it, and tap "since last season" to switch back. This starts with each player\'s next season of daily progs.',
	},
	{
		n: 1541,
		date: "2026-12-18",
		text: "Daily progs: a big jump at preseason no longer hints at how the rest of a player's year will go. Preseason jumps are the same size as before, but more of each year's luck now plays out during the season, so players rise and fall less predictably. Where each year ends has exactly the same odds as before.",
	},
	{
		n: 1540,
		date: "2026-12-18",
		text: "Team History: a player who is still playing can now have his jersey number pre-retired, with the Pre-retire switch in the Players table. When he retires, the team retires his number. Until then nobody else on the team can wear it (he still can, if he comes back). CPU teams now do this for their own greats too.",
	},
	{
		n: 1539,
		date: "2026-12-18",
		text: "Daily progs are now off for new leagues. Any league can turn them on in League Settings, under Players, Daily Progs (they start next preseason). With them on, sims now spend about half as long on them: a season with college about 14% longer than with daily progs off (was 28%), pro only about 4% (was 8%). Ratings and potentials come out exactly the same as before.",
	},
	{
		n: 1538,
		date: "2026-12-18",
		text: 'Fixed the game sometimes getting stuck on the loading screen ("Loading backend..."), even after a hard refresh. The copy of the game your browser saves could keep a broken file if a new version came out while it was saving; now it only keeps files it has checked. If loading ever fails anyway, the game tries again by itself, then shows a Reload button.',
	},
	{
		n: 1537,
		date: "2026-12-18",
		text: "Nightly Recap on phones: the plays no longer stutter and freeze. The next games' clips used to be made while a game's plays were showing, which made the picture skip; now they are made while the GAME RECAP and FINAL cards are up, and whatever 3D picture is playing on a phone has nothing else made beside it.",
	},
	{
		n: 1536,
		date: "2026-12-18",
		text: "3D games: a shooter who catches the ball facing away from the basket now turns to face it as the pass comes, and is square to the rim before he goes down into the shot, the way NBA shooters are. He no longer spins around in the middle of the jump shot with his feet still pointed at the passer, and his feet step around and set square under him.",
	},
	{
		n: 1535,
		date: "2026-12-18",
		text: "3D game openings: the team logos on the two big balls no longer have a faint box around them.",
	},
	{
		n: 1534,
		date: "2026-12-18",
		text: "Daily progs: player ratings now change a little at a time through the season instead of all at once in the preseason. A quarter of the year's change shows at the preseason and the rest comes day by day through the Finals, so young players climb and veterans fade as the season goes, the way they do in the NBA. Over a full year the odds are exactly BBGM's. The +/- beside a rating is still since last season, and the player page also shows the change since opening night. On for new leagues; existing leagues can turn it on in League Settings (Players, Daily Progs), starting next preseason.",
	},
	{
		n: 1533,
		date: "2026-12-18",
		text: "3D games: the player with the ball moves his feet, hands and the ball together. Far fewer walks with the ball (about 1 hold in 90 instead of 1 in 20), the ball is held in close to the body the way NBA players hold it instead of out at arm's length, and catching, picking up the dribble and passing no longer snap the arms. Dribbles are picked up at the top of the bounce, and a player backing up with the ball keeps his hand on it.",
	},
	{
		n: 1532,
		date: "2026-12-18",
		text: "3D games: arms move more smoothly around other players. A hand that would go into another player is drawn in as he comes up to him, eased over a few frames, instead of being snapped out of him a frame at a time, and an arm reaching out straight slows as it straightens instead of stopping dead. About a fifth fewer arm and elbow snaps.",
	},
	{
		n: 1531,
		date: "2026-12-18",
		text: "3D games: fewer long holds early in the shot clock. The player who brings the ball up no longer sits on it waiting to make a late pass to the shooter: the ball moves around first, the way NBA possessions go, and a player who looks for a pass and finds it covered keeps moving instead of standing where he meant to throw from.",
	},
	{
		n: 1530,
		date: "2026-12-18",
		text: "Nightly Recap: a game's GAME RECAP card now stays up until the 3D court is actually showing, instead of coming off onto a black picture with only the score bug for a second or two (mostly on phones).",
	},
	{
		n: 1529,
		date: "2026-12-18",
		text: "3D games and recap clips: a shooter pulling up off a run now brakes over his last two steps into his jumper, the way NBA shooters do, and goes up drifting just a little. Before, he could run through his dip at full speed and slow down in mid-air. The back foot on that last step also comes through low instead of kicking up behind him.",
	},
	{
		n: 1528,
		date: "2026-12-18",
		text: 'College player pages: a player likely to stay in school now shows just his Draft Scouting rank next to his draft odds ("Draft odds: 24% (ranked #48)"). The "pick 40 if he goes" part is gone.',
	},
	{
		n: 1527,
		date: "2026-12-18",
		text: "College scouting: a \"Watch List only\" checkbox on the college Daily Schedule (also on League Leaders, Top 25 and the new Scouting Report) makes the college side act as if the players you flagged are all there is. Only their games show on the Daily Schedule, scores bar and ticker, game cards and top performers show only their lines, League Leaders ranks only them, and the Top 25 lists which of them play for each ranked school. It's your own setting and your own Watch List, on this device. New Scouting Report page (Players menu, college side): each flagged player's last game line, his season next to his last five games with an up or down arrow, his draft odds and projected pick, and the latest news about them.",
	},
	{
		n: 1526,
		date: "2026-12-18",
		text: 'Roster page: the "Rest in garbage time" switch no longer takes a row of its own. On a phone it sits in the gap beside Injuries, under the team\'s info; on a computer it sits under Play Through Injuries.',
	},
	{
		n: 1525,
		date: "2026-12-18",
		text: "3D games and recap clips: jump shots start from set feet. A shooter's last steps now put both feet under him, side by side, before he dips into his jumper (a quick 1-2 or a hop, like in the NBA), instead of running or lunging through the dip with one leg swinging out behind him. Holding the ball, he keeps his pivot foot down and squares up with the other.",
	},
	{
		n: 1524,
		date: "2026-12-18",
		text: "3D games run smoother on iPhones: when a frame started a few milliseconds late, the next one was being skipped, which cost about one frame in ten. Frames now keep to the screen's own beat, so a late start doesn't drop the frame after it.",
	},
	{
		n: 1523,
		date: "2026-12-18",
		text: "A player's quick look keeps everything about him in the colored top section: his contract, draft and college sit under his name, his skills under his Overall and Potential, and an injury shows there too.",
	},
	{
		n: 1522,
		date: "2026-12-18",
		text: "3D games: players stop walking with the ball. A player standing with it keeps one foot planted and steps around it with the other, and if he's heading somewhere he puts the ball on the floor as he sets off instead of taking a few steps first. A player who catches it on the move still gets his two steps, and step-backs and hesitations now always start off the dribble.",
	},
	{
		n: 1521,
		date: "2026-12-18",
		text: "3D games: players don't stand holding the ball for ages any more. A ball handler who looks for a pass and finds it covered moves it on soon after, the way NBA players do, instead of starting a whole new long hold, and the pass that sets up a shot no longer waits till the last moment.",
	},
	{
		n: 1520,
		date: "2026-12-17",
		text: "3D games and recap clips: catching and shooting look like a pro now. A player running in for a pass shows his hands at his chest instead of throwing both arms straight up over his head, a catch gives with the ball into his chest instead of holding it out at arm's length, and he carries it at his chest on every kind of step (no more ball swinging down by his hip on a jog) right up into his shot.",
	},
	{
		n: 1519,
		date: "2026-12-17",
		text: "3D games: on a free throw after an and-one, the players who aren't on the lane now wait out behind the three-point line until the shot is up, like in the NBA. They had been running in early and standing right next to the shooter.",
	},
	{
		n: 1518,
		date: "2026-12-17",
		text: 'Roster: new "Rest players in garbage time" switch, from Basketball GM (on unless you turn it off). In a blowout late in a game your starters and top reserves sit and the end of your bench plays; turn it off to keep your normal rotation. Every team now judges garbage time by the lead against the time left (starters begin to sit around 24 up with 9 minutes left, or 19 up with 4 left), and schools you coach get the switch too.',
	},
	{
		n: 1517,
		date: "2026-12-17",
		text: "Quick look at a game still to come, cleaned up: the betting line is in the colored band now (each team's spread by its name, the over/under under the date), each starting five is one tidy line a player with the numbers lined up in columns, and the teams' stats per game sit between the fives with no box around them. This season's meetings run along the bottom, and the empty space is gone.",
	},
	{
		n: 1516,
		date: "2026-12-17",
		text: "Box scores: each game in \"All games this day\" is now a small card in the Daily Schedule's look, each half in its team's colors that season with its logo, record and score, Final and the pregame line in the middle, and each team's best player under its half.",
	},
	{
		n: 1515,
		date: "2026-12-17",
		text: 'Draft picks are written one short way now: R2 P25 for round 2, pick 25. A player\'s quick look reads "Drafted 2021 R2 P25" (first-rounders too, like R1 P7), and so do the draft class quick look, the pick list for readying up in shared drafts, the 3D draft broadcast and trade trees.',
	},
	{
		n: 1514,
		date: "2026-12-17",
		text: "3D games: who brings the ball up now depends on the play, the way it does in the NBA. The point guard no longer brings up nearly every trip: the player who goes on to score on his own, the one who makes the pass, or the man who grabbed the rebound often brings it up himself.",
	},
	{
		n: 1513,
		date: "2026-12-17",
		text: "3D games: ball screens are really set now. The screener plants his feet and holds the screen, the ball handler comes off his hip and goes past him, and then the screener rolls to the rim or pops out the way NBA screeners do (learned from real NBA tracking of every ball screen).",
	},
	{
		n: 1512,
		date: "2026-12-17",
		text: "Live scores at the top: a college game being played live now shows both schools' logos and abbreviations, the same as an NBA game, and says Half at halftime.",
	},
	{
		n: 1511,
		date: "2026-12-17",
		text: "Live games: the faces in the Box Score tab wear their team's jersey again, instead of bare shoulders. They had been losing it to the faces on the court out of sight, and now no face on any page can take another's jersey.",
	},
	{
		n: 1510,
		date: "2026-12-17",
		text: "3D games: a player who scores without an assist now works for it the way NBA players do. He usually has the ball for a few seconds first (often bringing it up and keeping it) instead of catching it and shooting right away. Shots set up by a pass are unchanged.",
	},
	{
		n: 1509,
		date: "2026-12-17",
		text: "3D scenes: players and coaches stand and sit more like real people. Folded arms fold across the chest instead of crossing in an X, idle hands rest relaxed instead of stiff with the fingers spread, hands held in front rest one over the other, and talking hands stay low and easy. Anyone on his phone now holds an actual phone, and the card players on the plane hold their cards.",
	},
	{
		n: 1508,
		date: "2026-12-17",
		text: "A game still to come now shows more in its quick look: each team's starting five, point guard to center, with every player's position, rating and PTS, REB, AST and PER, the two teams' per-game stats side by side, and how they've done against each other this season.",
	},
	{
		n: 1507,
		date: "2026-12-17",
		text: "3D games: when players are shown with their flat drawn faces instead of 3D heads (on phones while the game is still loading or short on memory), those faces are back to their old, bigger size. 3D heads keep the new, slightly smaller size.",
	},
	{
		n: 1506,
		date: "2026-12-17",
		text: "Box scores: \"All games this day\" is tighter. The date (tap it for the Daily Schedule) and the toggle share one slim bar, and the day's games open as one table, two lines a game: each team's logo, record, score, pregame line and best player.",
	},
	{
		n: 1505,
		date: "2026-12-17",
		text: "A player whose face was saved without its jersey part (pasted into the Edit face box, for one) is drawn in his team's jersey again, on every page. A face pasted there is now saved whole, and when the league can't save it right then (a shared league still catching up), the box stays open rather than showing a face that wasn't saved.",
	},
	{
		n: 1504,
		date: "2026-12-17",
		text: "3D games: a player holding the ball without dribbling keeps his pivot foot down. After the steps it takes him to stop with it, he stays put and turns on his pivot until he passes, shoots or puts it on the floor, instead of shuffling his feet and walking with it.",
	},
	{
		n: 1503,
		date: "2026-12-17",
		text: "Every other quick look now shows its page too, a size smaller: a trade's full lists with contracts, ratings and Win Shares after the trade; a team's rating, MOV and roster table with its starting five; a box score's line score, Four Factors and each team's top players; a season's champions and awards; a draft class's top picks; a franchise's history and best players; standings tables; a rivalry's all-time record; a series' leaders and team stats; and every game of a night with records and its top performers. Starting lineups go 1 to 5, point guard to center, with each player's position, Ovr/Pot, PTS, TRB, AST and PER, and the browser's own tooltip no longer pops up over a link that has a quick look.",
	},
	{
		n: 1502,
		date: "2026-12-17",
		text: "3D games: players' heads are a little smaller on their bodies - still big and stylized, just not as oversized - with necks to match, and long hair still falls to the shoulders.",
	},
	{
		n: 1501,
		date: "2026-12-17",
		text: "3D games: players who catch the ball don't start dribbling every time anymore. Like NBA players, they often hold it, look and pass or shoot, and when they do put it on the floor it's when NBA players did, going by how long they've had it, how soon they'll let it go, how fast they're moving and where the defense is. Half-court touches have fewer dribbles, 2.0 instead of 2.25.",
	},
	{
		n: 1500,
		date: "2026-12-17",
		text: "3D highlights, plays you tap on a game's page and Nightly Recap games now open faster: a clip is drawn in the plain look phones use when they need room, with simple heads, small jersey lettering, coarser pictures around the court and a painted crowd. It stays that way for the whole clip, so nothing sharpens or swaps in the middle of a play.",
	},
	{
		n: 1499,
		date: "2026-12-17",
		text: "A player's quick look now shows the top of his page: his number, position, team, age, height and weight with his Overall and Potential on his team's colors, then his contract, draft and college, all his ratings laid out like his page, and his Summary line for this season and his career.",
	},
	{
		n: 1498,
		date: "2026-12-17",
		text: "3D games: pull-up jumpers slow down into the shot more smoothly, braking from the last dribble instead of stopping short or gliding into the jump, and shooters drift on the way up only as far as there is room. Defenders closing out on a shooter now pick a path that doesn't run into him as he drifts and lands, so fewer jumpers go up wide open.",
	},
	{
		n: 1497,
		date: "2026-12-17",
		text: "Even more links have quick looks. A day on the schedule shows its games and scores. A playoff series shows where it stands, every game and each team's top two players in it. A rivalry shows the two teams' record against each other, their playoff series and their latest games. A standings link shows the top of each conference.",
	},
	{
		n: 1496,
		date: "2026-12-17",
		text: "More links have quick looks. A season or its playoffs shows the champion, how the finals went and the top award winners. A draft class shows the first pick big and the next five picks with how good they are now. A trade shows what each team got. A team's History link shows its record all time, its playoff trips and titles, and its best players ever.",
	},
	{
		n: 1495,
		date: "2026-12-17",
		text: "3D games on phones now go lean whenever the phone needs the room: while the game is still being built beside the picture, or when the phone runs short of memory, every player's head is drawn the old way (no heads with depth made), jersey lettering comes from its small copy, and the arena's pictures are a bit coarser. Once the game is built and memory is calm, the full detail comes back on its own. Phones also no longer keep the courtside fans' big source pictures after they're used, and the arena's LED board screens are painted only when shown. Computers are unchanged.",
	},
	{
		n: 1494,
		date: "2026-12-17",
		text: "3D games: players in a set play now get where the play sends them more like NBA players do, the screener, the man he screens for and both defenders, about a foot closer to their spots on average. Also fixed: a pass that gets stolen is no longer thrown over the top straight off the dribble from waist height.",
	},
	{
		n: 1493,
		date: "2026-12-17",
		text: "Teams and players now have quick looks too. Hover over a team or player link on a computer, or press and hold it on a phone. A team's card shows its record and place, points scored and allowed with their league ranks, and its starting five with faces (schools on the college side get the same card). A player's card shows his number, position, age, height, contract, ratings, skills and his line this season. Game cards now have both teams' colors across the top like the box score, with each team's leaders side by side.",
	},
	{
		n: 1492,
		date: "2026-12-16",
		text: "Games now have a quick look. Hover over a game on a computer, or press and hold it on a phone, and a card shows it: for a game played, the score by quarter and each team's best three players with their lines; for a game to come, both records, the line and over/under, the sim time when auto play is on, and each team's three best players with their averages. A plain tap still opens the game. Holding a link on a phone no longer brings up the browser's own link preview and Open in New Tab menu.",
	},
	{
		n: 1491,
		date: "2026-12-16",
		text: "The Show more part of a game's recap is cleaned up. Each team's best player is now a small picture with his line in plain text, and Plays of the game is a short list (picture, what happened, when, and a play button) instead of the big scrolling tiles. Each best player's own best play is now in that list.",
	},
	{
		n: 1490,
		date: "2026-12-16",
		text: "3D games: the offense now picks its next action the way real NBA teams do, learned from 631 tracked NBA games: a ball screen, a handoff, a screen away from the ball, a cut, a drive, a post-up or an isolation, who runs it, and how the defense covers it. You'll see more screens away from the ball (and screens one after another), handlers attacking off ball screens more, more switches, and more kick-outs off drives.",
	},
	{
		n: 1489,
		date: "2026-12-16",
		text: "Phones now build only one 3D game at a time, and build nothing at all while a 3D game is starting up. Before, a phone could have two builders going (for example the Nightly Recap's next games) right as you opened a game, which is what closed the page on an iPhone 15 within seconds. Computers are unchanged.",
	},
	{
		n: 1488,
		date: "2026-12-16",
		text: "3D on phones now keeps to a fixed memory budget. The players and referees always get their 3D heads; the coaches, the scorer's table, the photographers and the rest of the crew get them only while there's room in the budget, and otherwise keep their drawn heads (only a few pixels on a phone). In one game on an iPhone the heads alone had grown to about 240 MB; now they stop at about 60. Phones also only sharpen the 3D picture when there's room left in the budget. Computers are unchanged.",
	},
	{
		n: 1487,
		date: "2026-12-16",
		text: "Your team's 3D game is now built in the background as soon as the night's results are in (simmed by you or by a league mate), while no 3D game is on, and saved on your device. When you watch it, it loads in a moment and nothing is built while you watch, which is what made phones close the page partway through a game. A game that isn't built yet is built while you watch, the same as before. Every device still sees exactly the same game.",
	},
	{
		n: 1486,
		date: "2026-12-16",
		text: "Player Ratings (and Player Bios) on the pro side now list the college players in the coming draft classes as draft prospects (DP), not only the ones who have declared or come from overseas, so you can scout them there. They are the same players Draft Scouting lists.",
	},
	{
		n: 1485,
		date: "2026-12-16",
		text: "Took back #1484. Keeping the 3D builder going on a phone that is low on memory seemed to make it run out while watching, so the phone again starts a fresh builder for each piece when it is low. It is a little slower to build but holds less memory while you watch.",
	},
	{
		n: 1484,
		date: "2026-12-16",
		text: "3D games on phones keep coming in quickly while you watch. When the phone ran low on memory it threw away the builder between pieces, so every later piece was built again from the tip and took longer and longer. The builder now keeps going on the same game and only starts fresh between games.",
	},
	{
		n: 1483,
		date: "2026-12-16",
		text: "Fixed the 3D picture on your team's Roster page (the practice gym, the plane, the locker room...) sometimes coming out very blurry. Once it had run slowly on a device, it was remembered for days and drawn with a few pixels blown up to fill the box. Small 3D pictures now always draw sharp. It also no longer sometimes waits forever before showing up.",
	},
	{
		n: 1482,
		date: "2026-12-16",
		text: "3D games are now built in pieces of a few minutes each, one straight after another, instead of a quarter at a time, and each piece carries on from where the last one stopped instead of starting over from the tip. A game can start as soon as its first piece is ready (on one test game, 9 seconds instead of 16), the rest keeps coming while you watch, and building it uses less memory. Every device still sees exactly the same game.",
	},
	{
		n: 1481,
		date: "2026-12-16",
		text: "In a player's Game Log, the summary row for the games you highlight now shows GS as the number of games started, not an average.",
	},
	{
		n: 1480,
		date: "2026-12-16",
		text: "Fixed 3D games on phones with Key Plays on getting stuck on the pregame show and never starting. The game now gets the whole first quarter ready before it starts, like Key Plays needs.",
	},
	{
		n: 1479,
		date: "2026-12-16",
		text: "3D games on phones now start with the things around the game drawn coarser (the people in the courtside seats, the arena lights, the boards and screens round the court) and the picture a little smaller, so a game starts with less memory in use. Once the game is ready and the phone has had memory to spare for a while, it steps back up to full detail at a dead ball, and it steps down again right away if memory runs short. Computers are unchanged.",
	},
	{
		n: 1478,
		date: "2026-12-16",
		text: "Fixed an error that could stop a game's recap (and other pages showing standings) from loading while a game was still being watched live, when the same two teams had more than one game held back.",
	},
	{
		n: 1477,
		date: "2026-12-16",
		text: "3D warm-ups: the collar of the warm-up shooting shirt now ends cleanly against a player's neck, with no jagged bits at its ends. His jersey under it no longer shows in pieces through the collar; his own skin is there instead.",
	},
	{
		n: 1476,
		date: "2026-12-16",
		text: "3D games: the stubble shadow on a player's cheeks and jaw fades out softly now, instead of ending in a hard line across his face from the corner of his mouth to his ear, and the corner of his jaw is rounded.",
	},
	{
		n: 1475,
		date: "2026-12-16",
		text: "3D games: the first quarter is now prepared in two halves, split between two free throws, so a game starts with less memory in use (phones were running out) and is ready to play sooner. With Key Plays on, the plays start once the whole first quarter is ready.",
	},
	{
		n: 1474,
		date: "2026-12-16",
		text: "Latest Basketball GM updates brought in. A new Roster Composition button in the top bar shows how your starters and bench rank against the league in each rating, and on the college side how your school ranks against the other schools. Tap a rating to see the players behind it, and pin it open or drag it around while you play. It replaces the position counts that were on the Roster, Free Agents, Re-sign Players and Draft pages. Also: seasons whose ratings were changed in God Mode are marked in a player's ratings table, table sort arrows are clearer, and a +/- that rounds to zero shows as 0.0 instead of -0.0.",
	},
	{
		n: 1473,
		date: "2026-12-16",
		text: "3D games: the ends of a warm-up shirt's collar no longer show little light flecks of the jersey underneath poking through.",
	},
	{
		n: 1472,
		date: "2026-12-16",
		text: "3D games: the line where a player's jaw meets his neck is smooth now, instead of his neck showing through his jaw in a ragged edge, and players with cornrows no longer have a ragged flap of skin under the ear.",
	},
	{
		n: 1471,
		date: "2026-12-16",
		text: "3D games: collars, cuffs and hems on warm-up shirts, street clothes and coaches' and officials' clothes sit clean now, instead of showing a jagged row of dark notches where the skin under them had been cut away.",
	},
	{
		n: 1470,
		date: "2026-12-16",
		text: "3D games: players' bodies are built on a real human body now instead of rounded tubes: collarbones, sloped shoulders, a real chest and back that narrows to the waist, elbows, knees and calves, with the same proportions as before. Uniforms, warm-ups, coaches' and officials' clothes and street clothes are all refit to it, and jerseys tuck into the shorts the way real ones do.",
	},
	{
		n: 1469,
		date: "2026-12-16",
		text: "3D games on phones: the game is worked out only once the court's picture is ready, instead of both at the same moment, so a phone no longer runs out of memory and reloads the page a few seconds into the pregame show. The pregame show may run a few seconds longer while it does.",
	},
	{
		n: 1468,
		date: "2026-12-15",
		text: "3D games: the man guarding the ball stays between his man and the basket the way NBA defenders do, instead of standing behind a ball handler who has walked past him.",
	},
	{
		n: 1467,
		date: "2026-12-15",
		text: 'Daily Schedule: the top five games under the Nightly Recap no longer repeat the score in their headlines, since the score is right above each one ("Beavers rout Whalers", "Raptors beat Rockets in OT").',
	},
	{
		n: 1466,
		date: "2026-12-16",
		text: "3D games: a player who picks up his dribble late and pulls up stops gliding forward once his jump has started, and the game now knows exactly where a player jogging at an even pace is, so what happens around him lines up with where he is drawn.",
	},
	{
		n: 1465,
		date: "2026-12-16",
		text: "Schedule calendar: every game still to play shows its point spread, the same line as in Upcoming Games below it, not only the next game. College schools' calendars too, and the dashboard's calendar.",
	},
	{
		n: 1464,
		date: "2026-12-15",
		text: "Daily Schedule: a finished night's Stories start with the Nightly Recap video, and the big top headline is gone. Under the video are the night's top five games, each with both teams' logos and score, the headline and its star's face on his team's color.",
	},
	{
		n: 1463,
		date: "2026-12-15",
		text: "Daily Schedule: a finished night's Scores are back on the team-colored game cards, with each team's top player and the game's headline under the card, in place of the plain list.",
	},
	{
		n: 1462,
		date: "2026-12-15",
		text: "3D games: players' faces come alive. They blink, their eyes follow the ball, the rim when they shoot and the man they are passing to, and their head tips up or down after their eyes. They shout on a dunk, a block or fighting for a rebound, talk when they argue a call or call out a play, smile at high fives and after a swish, and breathe harder through the mouth the more tired they are. Heads no longer turn to face the camera.",
	},
	{
		n: 1461,
		date: "2026-12-15",
		text: "3D games start faster on phones: the simpler bodies far-away players are drawn with now come ready-made with the game, instead of every phone working them out for a few seconds at the start of each game while the first quarter is still being built. The 3D game's Thread button only shows on a phone that still has that test turned on, and only turns it off.",
	},
	{
		n: 1460,
		date: "2026-12-15",
		text: "3D games: after a basket or a free throw, defenders keep drifting back the way NBA defenders do while the other team brings the ball up, instead of stopping high up the floor and then sprinting off again once the ball comes. Defenders standing still and then bursting off happens half as often as before.",
	},
	{
		n: 1459,
		date: "2026-12-15",
		text: "3D games: players have one skin from head to toe. Faces, arms and hands now match, light skin keeps its color under the arena lights instead of washing out to white, and shadows on skin are warm instead of grey. Palms and nails are lighter, knuckles, elbows and knees a little darker, and ears, noses and cheeks pinker, the right amount for every skin tone. The longer and harder a player has been on the floor, the more he sweats: his skin gets a wet shine and his face and ears flush, and it fades again on the bench.",
	},
	{
		n: 1458,
		date: "2026-12-15",
		text: "3D games: dunks move like real ones. Two-hand and one-hand dunks now play body motion taken from real NBA dunk film: the ball carried up in both hands and thrown down at the top, the hang on the rim, and the drop back down. After the slam the dunker eases off and runs on out of it the way NBA players do, instead of pulling up dead under the rim.",
	},
	{
		n: 1457,
		date: "2026-12-15",
		text: "Every 3D picture has the same controls now: a game, a replay, a player's highlights, the Nightly Recap and a play opened on its own. Back, play/pause and next where they fit, then the sound, the gear and full size, always in the same spots. The speed is under the gear in all of them and is one setting, so a speed picked in one is the speed of them all (the recap's length is under its gear too). A player's highlights and plays opened on their own can be paused now.",
	},
	{
		n: 1456,
		date: "2026-12-15",
		text: "3D games: when a player changes his stride in the middle of a pass, his throwing arm keeps going with the throw instead of hanging back where it was, so the ball leaves his hands on a real throw. A player pulling up off the dribble keeps his speed a little longer and brakes in the last moments before he jumps, the way NBA players do.",
	},
	{
		n: 1455,
		date: "2026-12-15",
		text: "Daily Schedule stories: the play buttons on the stories and the Plays of the Night row are gone, so the page is shorter (the night's recap video still shows the plays). The top story now pictures the player its headline is about. The standings box puts tied teams in the same order as the Standings page, using its tiebreakers, and draws the same play-in and playoff lines.",
	},
	{
		n: 1454,
		date: "2026-12-15",
		text: "The 3D player on the Gear page is drawn the way the 3D game draws players now: his real 3D head, with its eyes, eyebrows, hair and beard, instead of the old flat drawn face, and the same body and uniform as in games. The same goes for the team Gear page, the jersey editor and the 3D jerseys window.",
	},
	{
		n: 1453,
		date: "2026-12-15",
		text: "3D games: dunks and layups no longer speed up or slow down in mid-air. A player leaves the floor at the pace his last steps give him and flies on at that pace to the rim, like NBA players do, so a man coming in hard goes up farther out and carries on under the rim instead of stopping dead in the air.",
	},
	{
		n: 1452,
		date: "2026-12-15",
		text: "Fixed the score by quarter getting cut off at the bottom of a game's banner on a computer or tablet.",
	},
	{
		n: 1451,
		date: "2026-12-15",
		text: "3D games: defenders now get back on defense at the pace real NBA players do, jogging back when they are already ahead of the play and nobody is pushing the ball, and running harder the farther they have to go or when the ball is pushed at them, instead of sprinting flat out every time. After a missed free throw, the players on the lane who can't get to the rebound head back as soon as it's taken, and the players up top no longer drift back while the ball is in the air. In set plays, players now run off the screens set for them.",
	},
	{
		n: 1450,
		date: "2026-12-15",
		text: "3D games: players' eyes, eyebrows and mouths aren't drawn on their faces any more. Each player has real eyes with colored irises, eyelids and lashes, eyebrows made of hair in his hair color, closed lips with some color to them, and ears with their folds. Faces still follow each player's picture, so you can tell who's who. Mouths stay closed for now, so smiles from the pictures don't show.",
	},
	{
		n: 1449,
		date: "2026-12-15",
		text: "3D game sound: sneakers squeak like real shoes on a wood floor now, a plant and then one steady squeak for as long as the player slides, each player's shoes at their own pitch, instead of chirping like birds. Home baskets get a crowd roar right as the ball drops, bigger for threes, dunks and late in close games, and the road team's fans can be heard cheering theirs, with or without a Sound Pack.",
	},
	{
		n: 1448,
		date: "2026-12-15",
		text: "Game recaps open with the whole game in a few sentences: who won and whose night it was, how it was won (the run that took the lead, the quarter that broke it open, or the fourth-quarter comeback), and the other big nights on both teams. On a game's page that opening paragraph is all you see until you tap Show more.",
	},
	{
		n: 1447,
		date: "2026-12-15",
		text: "3D games: chest passes look like real ones now. The passer pushes the ball straight out from the chest and lets it go about shoulder high, instead of lifting it up past the chin, and afterward the arms stay pointed at the target with the hands turned out, instead of flinging out wide. Bounce passes are pushed out at the floor and followed through the same way.",
	},
	{
		n: 1446,
		date: "2026-12-15",
		text: "3D games: long lob passes no longer float way up in the air. They go up and come down over the defense about as high as NBA passes that long. Dribblers bounce the ball lower when they dribble quickly and higher when they take it slow, the way NBA players do, and outlet passes after a rebound are thrown to meet the man as he gets there instead of after he stops and waits.",
	},
	{
		n: 1445,
		date: "2026-12-15",
		text: "3D plays you tap to watch (Plays of the Night, a game's plays, a player's best play) now start from the beginning of the play. Before, the play was already running while the picture was still black, so it showed up partway through. The window no longer jumps in size as the court appears, and these plays now run at the 3D speed you picked for games.",
	},
	{
		n: 1444,
		date: "2026-12-15",
		text: "Daily Schedule and game pages fit a lot more on the screen. The Daily Schedule has no title row now: the date sits on the strip of days, and tapping it opens the calendar. A finished night lists its scores a line per team with each team's top scorer, and the front page is tighter. On a game's page, the players who didn't play are one line under the box score, the team stats are in two columns, and the lineup faces are smaller.",
	},
	{
		n: 1443,
		date: "2026-12-15",
		text: "Daily Schedule: today and the days ahead look the way they did before, games first. The Stories front page is for nights that are over, and it's the whole league's night now, without the your-teams cards at the top. A game's page shows just the opening paragraph of its recap, with the best players, the plays of the game and the rest of the story under Show more.",
	},
	{
		n: 1442,
		date: "2026-12-15",
		text: "Nightly Recap: each play now starts with both teams already set up in it, instead of players running across the floor from wherever the last play ended. Shots go up from the spots the game had them, and layups and dunks are finished at the rim.",
	},
	{
		n: 1441,
		date: "2026-12-15",
		text: "3D games: dribblers keep the ball in the hand away from a defender reaching in from the side, even with another defender right in front of them, and with defenders on both sides they keep it on the side with more room. Crossovers no longer make the ball and the hand jump in height at the switch, a pass that gets tipped drops from where the hand touched it, and the ball stays put when a shot fake turns into something else.",
	},
	{
		n: 1440,
		date: "2026-12-15",
		text: "Daily Schedule: a night's games are now a front page on a new Stories tab, instead of one long article. Your teams come first, each with its best player's line, its place in the standings and its next game. Then the night's top story, Plays of the Night you can tap to watch in 3D, a story for every game, award race moves, and a standings chart of every team's place over the season (tap a team to pick it out). The full article is still there under Read the whole night. A game's page gets the same treatment: each team's best player with a tap to his best play, the plays of the game, and the takeaways and next games side by side, with the whole story a tap away.",
	},
	{
		n: 1439,
		date: "2026-12-15",
		text: "3D games: jump shots go up in a real arc now instead of a flat line drive. The ball gets as high as it does on NBA shots from the same spot, about 14 feet up on a midrange jumper and 15 and a half on a three.",
	},
	{
		n: 1438,
		date: "2026-12-15",
		text: "3D games on phones: the first 3D game you open after loading the page comes up sooner, instead of staying black for several seconds and then freezing for a second or two. With Key Plays on, skipping ahead into a later part of the game no longer stutters: the screen stays dark a moment longer while the next play gets ready. The games play out exactly the same.",
	},
	{
		n: 1437,
		date: "2026-12-15",
		text: "3D games: when a shot misses and the other team gets the rebound, the team that shot turns and heads back on defense as soon as they see the ball come off the rim, instead of waiting until someone has grabbed it. After a missed last free throw, the shooter and his teammates on the lane get back about a second sooner, and his teammates up top wait to see who rebounds it instead of drifting back while the ball is in the air.",
	},
	{
		n: 1436,
		date: "2026-12-15",
		text: "3D games and the Nightly Recap: the Full size button now fills the browser window instead of putting the browser into its own full screen, which was sometimes finicky. Press Esc or the button again to go back to the page.",
	},
	{
		n: 1435,
		date: "2026-12-15",
		text: "Trading with a league mate: Make it fair for both teams now runs the game's own \"What would make this deal work?\" search, with both teams judged the same way, so whatever one team gains the other gives up. It keeps everything you already checked, never adds anyone or any pick you X'd out, and stops as soon as the deal is even instead of piling on extra players and picks.",
	},
	{
		n: 1434,
		date: "2026-12-15",
		text: "3D games on phones: fewer of the long hitches where the game froze for a split second, most of all right after Key Plays skips ahead. Each clean-up of the phone's memory now finishes much faster instead of stopping the game for up to a fifth of a second. The games play out exactly the same.",
	},
	{
		n: 1433,
		date: "2026-12-15",
		text: "3D games: after a basket, the team that scored turns and heads back on defense as the ball goes through the net, instead of waiting until the other team takes it out. After a made last free throw, the shooter and the players on the lane head back down the floor right away rather than standing around. A player called off for a substitution leaves from where he is, a timeout stops everyone where they are, and a ball that rolls out of bounds stays out instead of drifting back onto the floor to the player fetching it.",
	},
	{
		n: 1432,
		date: "2026-12-15",
		text: "3D games: on the last free throw, the players spread out up top play it as the ball leaves the shooter's hand, backing off or heading in for the rebound, instead of standing still until someone has the ball. After a shot, a defender running back no longer gets to his spot early and stands waiting for the play to reach him; he keeps moving with it. Players also no longer throw a jab step or shot fake at a defender who has already left.",
	},
	{
		n: 1431,
		date: "2026-12-15",
		text: "3D games: dunkers carry on through the dunk the way NBA players do. A player who throws it down coming in from an angle keeps moving under and past the rim and lands on the run, instead of stopping dead under the basket. Flying through, he only grabs the rim for a moment and his hand slides off as he swings on, and heads and arms no longer go through the backboard.",
	},
	{
		n: 1430,
		date: "2026-12-15",
		text: "3D games on phones: getting the next part of a game ready while you watch now churns through about half as much memory, so the phone spends far less time clearing up after it and the game stays smoother while it builds. The games play out exactly the same.",
	},
	{
		n: 1429,
		date: "2026-12-15",
		text: "College in real-player leagues: made-up high school prospects no longer pile on top of the real draft classes. In draft years a real class already fills, the made-up kids are its depth players, the way BBGM fills a mostly real draft class, so drafts get much closer to plain BBGM's. Leagues that turned college on before today get a Fix College Classes button in League Settings that does the same for the classes already at school. In a shared league, the person in charge of simming presses it once and everyone gets it.",
	},
	{
		n: 1428,
		date: "2026-12-15",
		text: 'Trading with a league mate is simpler. The trade machine\'s offer panel is gone: on the Trade page, check whatever you want from both teams and press "Make it fair for both teams", which adds whatever else it takes for the deal to be fair for both sides, judged the way BBGM judges trades. Press Propose trade on a legal deal, answer Yes to "Did the (team) GM accept this trade offer?", and the trade is made.',
	},
	{
		n: 1427,
		date: "2026-12-15",
		text: "3D games: a driver picks the ball up just as he reaches his last steps to the rim, so the drive flows straight into the layup instead of getting there early and waiting on the last bounce. After a layup, players carry on through the air at the pace they jumped and only slow once their feet are back down. A dunk that's missed or blocked flies in at full speed and is stopped by the hit on the rim, not by the player easing up before he jumps. A player in the air on a layup or dunk is no longer nudged sideways mid-flight; the man on the ground steps aside instead.",
	},
	{
		n: 1426,
		date: "2026-12-15",
		text: "Shared leagues: ready-up steps (draft picks, free agency days, phase changes) no longer get stuck when the phone running them has a connection hiccup. The steps carry on within seconds, where before everyone could sit on \"Simming…\" for ten minutes. A free agency day's board signings now land with the day itself, so a retried day can never sign twice, and a phone that's put away lets an open one take the next step.",
	},
	{
		n: 1425,
		date: "2026-12-15",
		text: "3D games: each part of a game is built about a fifth faster again, on top of yesterday's speed-up, so games get going sooner and phones spend less time working in the background while you watch. The games play out exactly the same.",
	},
	{
		n: 1424,
		date: "2026-12-15",
		text: "3D games: players face and turn the way NBA players do on TV, measured on game film. Jogging across the floor with an eye on the ball, a player now turns his whole body toward the play, hips and all, instead of running square down his path with his chest twisted 50 degrees round to the ball. Players also turn less often and less jerkily (big turns down from 18 to 13 a minute, NBA 14; quick there-and-back turns from 4.6 to 2.1 a minute), and even at a sprint they stay turned a little toward the ball.",
	},
	{
		n: 1423,
		date: "2026-12-14",
		text: "3D games: shot blockers load up and get their hand to the ball right as it arrives, a layup or floater bumped in the air throws out the free arm and recovers before landing, and a shot that clips the edge or corner of the backboard kicks off it the way it really would, its spin changing at the moment it hits. A long offensive rebound gets a dribble back in before the putback, and a cutter keeps running through the catch before gathering for the layup.",
	},
	{
		n: 1422,
		date: "2026-12-14",
		text: "3D games: each part of a game is built about a fifth faster, so games get going sooner and phones spend less time working in the background while you watch.",
	},
	{
		n: 1421,
		date: "2026-12-14",
		text: "3D games: after a shot, players now keep up with their own run back down the floor. They used to jog to where they were headed at an even pace that got them there just in time, so they trailed their spot the whole way: defenders 5 seconds after a change of possession are now 23.5 feet from their basket instead of 26 (NBA: 21.5). Also fixed: a rebounder could start dribbling a moment before he had the ball chinned, and a passer's head could jerk round as the ball left his hands.",
	},
	{
		n: 1420,
		date: "2026-12-14",
		text: "3D games: players sink into their knees properly when they pull up from a run, with the feet staying planted, and ease into and out of speeding up and slowing down. One-handed dunks hang on the rim by that one hand, with the other arm out for balance, and dunkers come down from the rim in one smooth fall. Underhand layups let go of the guide hand earlier, and one-foot layups load the plant leg.",
	},
	{
		n: 1419,
		date: "2026-12-14",
		text: "Courts: every team's floor has the NBA Playoffs mark again in playoff games, on the bench-side sideline in each half like the real floors. Real leagues pick it up at the next preseason, or right away with Apply Team Info in League Settings.",
	},
	{
		n: 1418,
		date: "2026-12-14",
		text: "Courts: playoff, finals and home opener pictures placed on a team's court (like the NBA Playoffs logo) are no longer thrown away when Apply Team Info or a new season puts that team's real floor on. They stay in their spots on the new floor, and old replays keep them too.",
	},
	{
		n: 1417,
		date: "2026-12-14",
		text: "3D games: players' shoulders ease into and out of a lean as they speed up from a jog through a turn, instead of snapping to it, and a player's lean no longer jerks right before or after a replay cut.",
	},
	{
		n: 1416,
		date: "2026-12-14",
		text: 'Score bugs: lettering no longer loses the tops or bottoms of its letters at the edge of the box it was drawn in. The March Madness bug\'s round ("NCAA EAST" over "1ST ROUND") had the top of its first line cut off, and a few other bugs clipped the bottoms of big italic names and scores.',
	},
	{
		n: 1415,
		date: "2026-12-14",
		text: "3D games: after a rebound or a steal, the player bringing the ball up now pushes it while the defense is still getting back, like NBA guards do. Defenders used to run back faster than any NBA player does, so he nearly always saw all five back already and walked it up. Now they get back at real NBA speeds (harder on a fast break), and the ball crosses half court at about 12 feet a second on these trips instead of 10.8 (NBA: 13.7).",
	},
	{
		n: 1414,
		date: "2026-12-14",
		text: "Draft page in shared leagues: each player now has a single Draft button, and the Sim one pick, To your next pick, To end of draft and Sim to pick buttons are gone. The draft moves on with the ready-up, like the rest of the offseason.",
	},
	{
		n: 1413,
		date: "2026-12-14",
		text: "Pro player pages: one Include college checkbox next to the player's buttons now adds his whole college career to the page: stats, ratings, awards, feats, injuries, transactions and recruiting. It's off by default and your choice is remembered on this device. Draft prospects no longer show their college stats until you turn it on.",
	},
	{
		n: 1412,
		date: "2026-12-14",
		text: "Realistic Faces: new made-up players now get faces drawn from the hand-picked faces of real players, with the same heads, noses, mouths, hairstyles and builds, used as often as real players have them. Stubble, thin goatees, full beards and smile lines come in at the ages real players have them, and heavier players are drawn wider. Players you already have keep their faces.",
	},
	{
		n: 1411,
		date: "2026-12-14",
		text: "3D players turn their hips smoothly through a turn instead of in small jerks, and slow to a stop before turning back the other way. How far they lean into a stop or a cut now comes from exactly when each foot is on the floor.",
	},
	{
		n: 1410,
		date: "2026-12-14",
		text: "College leagues: players who entered the draft are pro players now. Clicking a prospect on the Draft or Draft Scouting page keeps you on the NBA side instead of flipping to College, and his page shows his college stats there until he plays a pro game.",
	},
	{
		n: 1409,
		date: "2026-12-14",
		text: "3D games: the camera follows the man dribbling instead of the bouncing ball, so it shakes about half as much on crossovers. The ball now falls and comes back up like a real ball on crossovers, spins the right way on drives across the floor, and stays on the same side of a player as he turns to pick it up. Bounce sounds come from the same timing as the ball. Players also follow curved paths more smoothly instead of cutting corners, and defenders closing out from an angle slow down sooner so they don't slide past their man.",
	},
	{
		n: 1408,
		date: "2026-12-14",
		text: "Shared leagues: a draft pick made on one device now always reaches everyone else. A pick could show up in the draft results and the news on every device while the player himself stayed in the draft pool everywhere but on the device that made it.",
	},
	{
		n: 1407,
		date: "2026-12-14",
		text: "In the 3D pregame close-ups, the players blurred in the background keep their heads on their shoulders: their heads were drawn in the wrong spot and twice too big, floating around the picture.",
	},
	{
		n: 1406,
		date: "2026-12-14",
		text: "3D players look steadier on their feet: each shoe now has a small shadow where it touches the floor, so planted feet no longer look like they float. Players coming out of a turn ease out of their lean instead of snapping upright, defenders sink a little into their legs when they stop hard, and stronger players' upper arms and thighs are a touch thicker.",
	},
	{
		n: 1405,
		date: "2026-12-14",
		text: "3D players bring the ball up the floor more like NBA players. The man bringing it up now reads the defense: with all five defenders back he walks it up at about 10 feet a second, the way NBA ball handlers do, instead of racing up at 14 every time. After a basket the ball now gets over half court about 3.7 seconds after the inbound pass is caught, close to the NBA's 4.0 (it was 2.8).",
	},
	{
		n: 1404,
		date: "2026-12-14",
		text: "The 3D game on iPhone and iPad is drawn the way it was before this morning's change again: the floor, the players' faces and the close-up shots are back to normal. Drawing it on its own, apart from the page, is off until it looks exactly the same.",
	},
	{
		n: 1403,
		date: "2026-12-14",
		text: "In Safari on iPhone and iPad (iOS 17 or later), the 3D game is now drawn on its own, apart from the rest of the page, so the box score, ticker and the rest of the page can no longer hold up its frames. It looks and sounds the same. Other browsers draw it as before for now, and if the 3D game ever can't start this way it goes back to the old way by itself.",
	},
	{
		n: 1402,
		date: "2026-12-14",
		text: "Smart CPU free agents now ask what the CPU teams would really pay them. Many good free agents used to ask far more than any Smart CPU team would give, sit unsigned all summer, and sign for almost nothing on opening night. Now most sign in the first days of free agency: in test leagues, free agents rated 55+ signing in the summer went from about 1 in 3 to more than 8 in 10. The best free agents ask about what they did before; role players and older players ask less, and those are the asks your team sees too.",
	},
	{
		n: 1401,
		date: "2026-12-14",
		text: "3D players get up the floor after the ball changes hands more like NBA players. The man catching the inbound pass is already on his way up the floor as it comes instead of standing still and then bursting off, teammates running up after a basket go only as deep as their spot in the play instead of past it and back out, and defenders running back after a shot no longer trail the play by a few steps. Stop-and-go starts on the way up the floor are down about 40%, and defenders are about 3 feet nearer their basket five seconds after a change of possession.",
	},
	{
		n: 1400,
		date: "2026-12-14",
		text: "3D game sound now keeps up at every speed. At 1.75x and 2x you hear every dribble, catch, bounce and sneaker squeak in time with the picture (they used to drop out), and long sounds like cheers, boos and the rim ringing last only as long as their moment of the game at that speed instead of running on into the next play. Nothing is sped up into a higher pitch.",
	},
	{
		n: 1399,
		date: "2026-12-14",
		text: "3D defenders get back after the ball changes hands more like NBA players: each one is on his man from the moment he sees the ball go the other way and gets back on his own, instead of running set paths that took him the wrong way first or past his spot and back. Defenders doubling back while getting back is down about 40%. Also fixed a rare glitch where a player could vanish for a second or two when a pass went right over him.",
	},
	{
		n: 1398,
		date: "2026-12-14",
		text: "More groundwork for smoother 3D on phones: the 3D game's sound, score bug and controls now talk to the court only by passing messages, so the court can move off the page's main thread next. The game sounds and looks exactly the same.",
	},
	{
		n: 1397,
		date: "2026-12-14",
		text: "3D games no longer jolt out of fast-forward. Coming out of a dead ball, the picture now eases from 18x back down to real speed over about 0.7 seconds instead of slamming on the brakes in a fifth of a second, so the next play comes up smoothly. A game takes about a minute longer to watch.",
	},
	{
		n: 1396,
		date: "2026-12-14",
		text: "Groundwork for smoother 3D on phones: every picture the 3D game paints (the floor, the crowd, the boards, uniforms and faces) can now also be painted off the page's main thread, the next step toward running the whole court there. Nothing looks or plays any different.",
	},
	{
		n: 1395,
		date: "2026-12-14",
		text: "3D games now take much less of a phone's memory. Every player's movements are kept packed as plain numbers, handed over from the background worker without being copied, and only what is on screen gets unpacked. A whole game leaves about 40% fewer pieces for Safari to go through each time it clears memory, and the game and how it looks are exactly the same.",
	},
	{
		n: 1394,
		date: "2026-12-14",
		text: "College History is faster: a past season takes about 37 seconds on a big league on desktop instead of about 51, and later seasons no longer get slower as the years pile up.",
	},
	{
		n: 1393,
		date: "2026-12-14",
		text: "Betting lines no longer change at tip-off. When a computer team has a hurt player, whether he plays is now decided as soon as the games are set, like the first game of a new playoff round, instead of again when the game starts on whichever phone sims it. So the line everyone saw before the game is the line it keeps.",
	},
	{
		n: 1392,
		date: "2026-12-14",
		text: "You can now use your own sounds in 3D games. In Global Settings, Sound Pack > Import takes a .zip of audio files, each named for the sound it replaces (cheer-0.mp3, bed2.wav and so on: the ? lists the names). Anything the pack doesn't have keeps the game's own sound. A pack stays on the device you import it on, and Remove takes it off.",
	},
	{
		n: 1391,
		date: "2026-12-13",
		text: "3D games should run a little smoother on phones again. Each frame now throws away about another tenth less for the phone to clear: working out how hard each player is driving, leaning into a turn and moving his feet no longer makes something new every time it checks where he is. The game and the look are exactly the same.",
	},
	{
		n: 1390,
		date: "2026-12-13",
		text: "3D games should run a little smoother on phones. Each frame now throws away about a fifth less for the phone to clear: every player's body is posed into the same memory each frame instead of new memory, and his pose is worked out once a frame instead of twice. The game and the look are exactly the same.",
	},
	{
		n: 1389,
		date: "2026-12-13",
		text: "3D games now have sound. Tap the speaker by the game's controls, or turn on Game Sound in Global Settings (with a Game Volume slider). The crowd swells on runs, close finishes and big plays and goes quiet for the home team's free throws, with the horn, whistles, the organ and music in dead balls, and on the floor the dribbles, sneaker squeaks, catches, swishes, rim and glass, each heard from where the camera is.",
	},
	{
		n: 1388,
		date: "2026-12-13",
		text: "Latest Basketball GM updates brought in. In God Mode, Danger Zone can reroll or clear progs for one team instead of the whole league, and the league now keeps a count of how many times progs were rerolled. Import Players has an Add to watch list option. Team Finances no longer shows $0 for this season for a rookie drafted after the season ended.",
	},
	{
		n: 1387,
		date: "2026-12-13",
		text: "In 3D games, players off the ball no longer hang around behind the backboard or stand right on the baseline in the corners. Like real players, each one now knows how long he's been in one part of the floor and moves on when a real player would, so men cut through under the basket instead of parking or crawling behind it. Long stays behind the basket are down by about a quarter, and stays in the lane now match real NBA tracking.",
	},
	{
		n: 1386,
		date: "2026-12-13",
		text: "In 3D games, players on offense no longer stand around in the lane for 8, 10, 12 seconds at a time. Like real players, each one now keeps his own three-second count: a couple of seconds in the lane and he steps back out before it runs on, unless he's driving in to shoot. Stays in the lane of 8 seconds or more are down by about two thirds.",
	},
	{
		n: 1385,
		date: "2026-12-13",
		text: "In 3D games, players no longer swing their whole body round for a split second and straight back. Walking up to slap a free throw shooter's hand, a teammate stays facing him the whole way instead of turning off toward the ball as he slows and back as his hand goes out, and a player drifting a step while a pass comes to him keeps facing the ball instead of turning the way he drifts. These quick turn-and-back moments are down by about three quarters.",
	},
	{
		n: 1384,
		date: "2026-12-13",
		text: "In 3D games, a player passing on the move no longer whips his whole body round to the pass and straight back. Jogging or dribbling, his hips open toward the pass only part of the way while his shoulders, arms and eyes do the rest, and he turns before he lets it go, not in the middle of the throw. Standing or nearly standing, he still squares up to it. These quick turn-and-back moments on passes are down by about half.",
	},
	{
		n: 1383,
		date: "2026-12-13",
		text: "In 3D games, players' legs no longer flick to another way of stepping for a split second and back: a jog that breaks into a couple of side steps, a defender standing up out of his stance for a moment and dropping straight back down, a step or two of walking backward in the middle of a backpedal. A player now sets off stepping the way he's about to go as he turns into it, keeps stepping the way he was until a new way actually lasts, and stays down in his stance through a quick push. These flickers are down by more than four fifths.",
	},
	{
		n: 1382,
		date: "2026-12-13",
		text: "In 3D games, players' knees no longer jump out of place for a frame while they walk, jog, slide and backpedal. Each leg now moves through its stride in time with its own foot on the floor, a heel comes up onto the toes only as fast as a real ankle can push it, and a foot leaving the floor swings forward with the player right away instead of being held back and then flung after him. Knee pops are down by more than half.",
	},
	{
		n: 1381,
		date: "2026-12-12",
		text: "In 3D games, right after a shot, a player who has to turn around and head somewhere else (back on defense, out to a new spot) now slows down and comes around the way real players do, at his own speed and only as hard as he needs to, instead of planting and sprinting straight back the other way. Sudden turn-backs after shots are down to the NBA's rate, and players running one way and then straight back are down by about an eighth overall.",
	},
	{
		n: 1380,
		date: "2026-12-12",
		text: "In 3D games, a pass to the player about to shoot no longer goes into a passing lane a defender has already closed. The shooter now gets to a spot where the ball can reach him, the passer and shooter work the lane open before the pass, and the passer only holds the ball waiting for an opening while waiting would actually open one (before, he often held it to the last moment and threw it into the defender anyway, and players cutting to the rim caught it late and in traffic). Passes going right past a defender are down by about a quarter.",
	},
	{
		n: 1379,
		date: "2026-12-12",
		text: "3D games should run smoother on iPhones. Near its memory limit Safari stops many times a second to clear memory, and each stop takes longer the more pieces the game is holding: once a 3D game is fully loaded it now holds about a quarter fewer, and each frame leaves a little less behind to clear (where the ball is and each player's skeleton are worked out once a frame instead of over and over).",
	},
	{
		n: 1378,
		date: "2026-12-12",
		text: "In 3D games, a pass thrown over the top of the defender in front of the passer now really goes over him: the passer takes the ball up over his head before letting it go (before, he often threw it the moment he picked it up, from his chest, straight into the defender), and the ball is lofted high enough to clear that defender's actual height. When there isn't time to get it up and over, he passes it another way. Passes going through a defender are down by about 40%.",
	},
	{
		n: 1377,
		date: "2026-12-12",
		text: "In 3D games, a defender standing where a pass is going now steps out of the ball's way as it flies by, the same way players already never walk through each other, instead of the ball flying through his body. Passes through a defender are down by more than half again.",
	},
	{
		n: 1376,
		date: "2026-12-12",
		text: "In 3D games, a player throwing an over-the-head pass now lifts the ball up smoothly over the whole wind-up instead of his hands snapping from his waist to over his head in a single frame. The glitchy-looking jump showed up about a dozen times a game; now it's almost gone.",
	},
	{
		n: 1375,
		date: "2026-12-12",
		text: "In 3D games, passes no longer fly straight through a defender standing in the way. With a man in the passing lane the ball now goes up over him or bounces past his feet, the way NBA passes do; bounce passes show up about as often as in the NBA (they almost never did before), long skip passes go over the top, and a defender standing right where a pass goes by takes a step off its line. Passes through a defender are down by about two thirds.",
	},
	{
		n: 1374,
		date: "2026-12-12",
		text: "In 3D games, players no longer whip around and sprint straight back the other way in an instant. They now slow down and turn the way a real player's body can, so sudden reversals are down by about half and turning back at full speed happens about a quarter less often.",
	},
	{
		n: 1373,
		date: "2026-12-12",
		text: "In 3D games, players line up for free throws the way NBA players do on film: the low defender stands below the block, the shooter's teammates in the next space up, everyone a step off the lane line and turned to face across the lane instead of square to the rim. On the last free throw most now bend over with their hands on their knees. Players standing or walking during dead balls now let their arms hang and swing naturally instead of holding them out in front.",
	},
	{
		n: 1372,
		date: "2026-12-12",
		text: "In 3D games, over-the-top passes now really go over the defender. The passer lifts the ball up over his head before letting it go, the pass is in the air long enough to arc over the man in front of him, and the catcher has his hands up for it when it arrives. Passes that went right through a defender are down by about a third.",
	},
	{
		n: 1371,
		date: "2026-12-12",
		text: "In 3D games, teammates near the ball handler no longer bounce in and out around him. A teammate who ends up close is no longer yanked straight back out and then drawn back in, and a player setting a screen now plants where he sets it and holds still instead of sliding along with the defender. Off-ball players turn straight back about a quarter less often, closer to real NBA players.",
	},
	{
		n: 1370,
		date: "2026-12-12",
		text: "In 3D games, players' knees no longer pass through each other when they turn sharply while walking. The foot on the side they turn to now steps around first and the other follows, so their legs stay apart instead of crossing.",
	},
	{
		n: 1369,
		date: "2026-12-11",
		text: "In 3D games, players boxing out now hold their arms like NBA players do on film: upper arms low by their sides, elbows bent, hands up at the chest, sometimes one arm out wide to feel for the man behind. Before, they held both arms up and out at the shoulders.",
	},
	{
		n: 1368,
		date: "2026-12-11",
		text: "In 3D games, players no longer keep changing their minds every step. The ball handler and the defenders turned straight back about twice as often as real NBA players; now they carry on with the move they've started unless the play changes (a pass, a catch, a shot coming), so possessions look less jittery and more purposeful.",
	},
	{
		n: 1367,
		date: "2026-12-11",
		text: "In 3D games, players no longer leave a foot planted far behind them as they jump for a layup or a block, or burst into a run. The back foot now comes up and swings through with them.",
	},
	{
		n: 1366,
		date: "2026-12-11",
		text: "Leagues with college have a new College History button at the top of League Settings. It plays the college seasons from before the schools arrived, starting from the season you pick: every past season gets its games, tournaments, polls, awards, recruiting and transfer portal, and pros drafted back then play their college years at their real schools on the way to their draft. Pro history isn't touched. Each season takes about a minute, and you can stop after any season and continue later.",
	},
	{
		n: 1365,
		date: "2026-12-11",
		text: "In 3D games, players' legs no longer stretch or shrink for a moment as a foot comes down onto the floor or up off it. It showed most on layup take-offs, where the leg used to stretch out long. Now the leg bends at the knee and stays its own length.",
	},
	{
		n: 1364,
		date: "2026-12-11",
		text: "In 3D games, players off the ball now let their arms hang at their sides the way NBA players do on game film, instead of holding them out in front of their hips. Help defenders keep their elbows in with their hands up a little, and shooters spotted up each stand their own way, some tall, some bent well over.",
	},
	{
		n: 1363,
		date: "2026-12-11",
		text: "Watching a league mate's game in 3D no longer leaves you on a black screen when you join partway through or their game gets ahead of yours. Your device now builds the quarter their game is on first, instead of every quarter from the tip, and keeps playing along with them while the next quarter is built.",
	},
	{
		n: 1362,
		date: "2026-12-11",
		text: "In 3D games, players running the floor now lean into their stride the way NBA players do on game film, a little further forward than before, and they no longer fold over as far when they burst into a run.",
	},
	{
		n: 1361,
		date: "2026-12-11",
		text: "The BONUS arrow on the score bug no longer runs into the word. It now sits a space away from BONUS, lined up with the letters, pointing at the team in the bonus.",
	},
	{
		n: 1360,
		date: "2026-12-11",
		text: "In 3D games, defenders up on the ball now get down in a real stance, bent well over at the waist with their chest out over their knees, as measured from game film, instead of guarding nearly upright. The same goes for sliding with their man and backpedaling in front of him.",
	},
	{
		n: 1359,
		date: "2026-12-11",
		text: "Global Settings has a new Table Layouts spot. Export saves how you've set up every table (column order, hidden columns, sorting, rows per page) to a file, and Import on another phone or computer loads that file, so your tables look the same there.",
	},
	{
		n: 1358,
		date: "2026-12-11",
		text: "In 3D games, players dribbling on the move now bend over the ball the way real guards do, measured from game film: pushing it up the floor with nobody in front of them, they lean into it as much as when they drive at a defender, instead of running it up more upright.",
	},
	{
		n: 1357,
		date: "2026-12-11",
		text: "3D layups no longer lean back. Players now stay upright through the layup the way real players do, still turning toward the rim in the air.",
	},
	{
		n: 1356,
		date: "2026-12-11",
		text: "In 3D games, layups now move the way real players' layups do, taken from game film: the ball carried up past the side of the head, the body turning toward the rim in the air, and back square as he lands. That's plain, power, reverse and finger-roll layups; scoops and layups where the ball comes down and back up look as before.",
	},
	{
		n: 1355,
		date: "2026-12-11",
		text: "More for 3D games crashing on iPhones: as a 3D game starts, the page now lets go of its own copies of the arena's lighting, the crowd's pictures and the painted stand-in crowd as soon as the graphics card has what it needs, instead of keeping them for a minute or the whole game. That's about 60 MB less held by the page through the start and the rest of the game. The game looks exactly the same.",
	},
	{
		n: 1354,
		date: "2026-12-11",
		text: "3D games on phones now build a game's quarters as you watch: the quarter you're on first, then the rest one at a time once the game is on the screen, instead of all of them while the game starts. Jumping ahead, like Last 2 minutes, builds the quarter you jump to right away and skips the ones in between, so you're not waiting on every earlier quarter.",
	},
	{
		n: 1353,
		date: "2026-12-11",
		text: "The \"Catching up\" sign's percentage now counts from where that catch-up started, so it goes from 0% to 100% instead of sitting at 99%. What it's catching up on now shows in full on its own line under the top bar, with the progress bar across the whole width.",
	},
	{
		n: 1352,
		date: "2026-12-11",
		text: "More for 3D games crashing to the final score on iPhones: as a game comes up, only the players on the floor and the referees get their 3D heads at first. The benches and the crew get theirs once the game's first part is ready, instead of everybody at once on top of everything else the start does. The 3D log now also keeps a game's first minute within a second, so a crash shows exactly where it happened.",
	},
	{
		n: 1351,
		date: "2026-12-11",
		text: "More for 3D games crashing to the final score on iPhones: the game now takes about a third less of the phone's graphics memory. Pictures for the arena, crowd and floor are sent at the size a phone screen can actually show, only the players the opening shows up close get close-up heads, the game being watched is prepared on its own before any other, and the first picture no longer builds every player at once.",
	},
	{
		n: 1350,
		date: "2026-12-10",
		text: "3D games crashing to the final score on iPhones: the phone was running out of memory as the game started, and iOS closed the page. The 3D game now notices when the phone is running short and waits on what can wait (players' 3D heads, games staged for later) until it has room again, and it frees its staging helper between quarters while memory is short. Heads also let go of their drawings as soon as they're used.",
	},
	{
		n: 1349,
		date: "2026-12-10",
		text: "In 3D games, a ball handler with a defender right up on him no longer pushes the ball or his hands into the defender's body. He keeps the ball off the man guarding him, pulled in or out to his side, with his hands and the dribble moving with it.",
	},
	{
		n: 1348,
		date: "2026-12-10",
		text: "Sportsbook: good playoff teams stuck behind two powerhouses are now priced like a real book prices them, not as a hopeless +200000. The title and conference odds now count the chance that a contender's stars get hurt during the playoffs, and the doubt real books keep about every team (matched to real DraftKings and Las Vegas boards, where a 55-win 3-seed behind the 73-win Warriors and 67-win Spurs was +1600). A 56-win team behind two 68-win teams went from about +25000 to +3500 in testing.",
	},
	{
		n: 1347,
		date: "2026-12-10",
		text: "The sportsbook's futures were rebuilt. Title, conference and division odds now work every playoff bracket out exactly instead of counting simulated seasons, and each team's playoff strength is measured by playing real playoff games on the game engine every sim day. Every board now carries a real book's margin (from about 4.5% on a two-team board up to about 25% on a full board before the season), teams with no real chance go up at +200000, and the college book's title, Final Four and conference boards work the same way. Spreads are now posted at the line each side covers half the time, so they read -110 instead of -125/+105.",
	},
	{
		n: 1346,
		date: "2026-12-10",
		text: "In 3D games, the defender on the ball handler no longer creeps in and parks right on top of him while he looks for a pass. Each defender keeps his own spacing the way real NBA defenders do, giving ground at a natural pace when he gets too close, so passes are no longer thrown from under a defender's chin.",
	},
	{
		n: 1345,
		date: "2026-12-10",
		text: "A live game no longer crashes to the final score part way through. If the phone stopped the game's background worker mid-game (iPhones do this when memory runs short), or a new version went live, the game reloaded the whole page right then and landed on the scores page. Now the live game always plays on to its final first.",
	},
	{
		n: 1344,
		date: "2026-12-10",
		text: "Daily Schedule: Sim CPU games now shows on a day with only CPU games too (it plays them all), not just on days that also have a user game.",
	},
	{
		n: 1343,
		date: "2026-12-10",
		text: "In 3D games, players running back after a shot now slow down as they reach their spot instead of running past it and coming back. A defender sprinting back on a fast break could run right under the basket behind the backboard and block a dunk through the glass; now he pulls up in front of the rim.",
	},
	{
		n: 1342,
		date: "2026-12-10",
		text: "Fixed 3D games that could stay black, or stuck on the matchup balls, while the plays went on underneath. The court no longer waits forever on the players being made ready before its first picture.",
	},
	{
		n: 1341,
		date: "2026-12-10",
		text: 'The "Catching up" sign at the top of a shared league got a new look: a progress bar under it, and a line that flashes what\'s being caught up on as it goes, like the night being added and how many games were played that night, a new phase starting, or the big news (trades, signings, injuries) as it comes in.',
	},
	{
		n: 1340,
		date: "2026-12-10",
		text: "In 3D games, the ball no longer jumps into a player's hands from several feet away. A pass, a rebound or a loose ball now travels all the way to where the player really is, no faster than a ball can go, and a loose ball rolls to the man who picks it up. Dunks are now thrown down in front of the rim with the hand that's out to the side, so the ball and the dunker's arm no longer go through the backboard, and a player catching an alley-oop takes off from where his dunk starts instead of from under the rim. Players running hard to contest a shot or chase a play now turn and run instead of sprinting backward.",
	},
	{
		n: 1339,
		date: "2026-12-10",
		text: "In 3D games, players no longer walk through each other or end up inside each other. Wherever two players would meet in the same spot, the one who isn't set where he is steps aside: the man with the ball, a shooter, a player going up for a rebound or lying on the floor stays put, and anyone else goes around him. A hand that would go into another player's body now stops at it instead, drawn back toward his shoulder or around the other man. And the man guarding the ball no longer creeps in to stand right on top of a ball handler who has held it a while: he stays as far off him as NBA defenders did.",
	},
	{
		n: 1338,
		date: "2026-12-10",
		text: "In 3D games, passes no longer fly through defenders. A passer now looks at where the ball will really go on its way to his teammate, with everyone still moving, and waits or looks for someone else while a defender will be in the way, and players stay out of the path of a ball already in the air. When a defender is close to the way anyway, the pass goes up over his head, as NBA passers throw it, and is caught up high. Players walking with the ball, like an inbounder stepping out after a basket, now turn to face the man they throw to.",
	},
	{
		n: 1337,
		date: "2026-12-10",
		text: "Watching several 3D games one after another no longer builds up memory, which could make a phone's page reload a few games in. A game you left before it was all prepared stayed in memory whole (players' heads, arena pictures, boards) into the next game, and the heads of a game you had left kept being made for a while after it. Both now go the moment you leave the game.",
	},
	{
		n: 1336,
		date: "2026-12-10",
		text: "In 3D games, defenders getting back after a turnover, a rebound or a basket no longer sprint back out up the floor to meet the ball and then turn round and run back. Each one keeps his place among how real NBA defenders sit while the ball comes up the floor, and gives ground as the play comes at him.",
	},
	{
		n: 1335,
		date: "2026-12-10",
		text: "3D games drop fewer frames. During play, the page under the court no longer redraws all at once with every play: the court and the score bug update right away, the plays, box score and charts follow a moment later in small pieces between frames, and sections you have scrolled away from wait until you come back to them. In the pregame show, the picture now stays dark until the arena is really ready, and the 3D heads' hair, beards and caps are prepared before the show comes up instead of the first time a player is seen, which froze the picture for about two seconds just after it started.",
	},
	{
		n: 1334,
		date: "2026-12-09",
		text: "Shared leagues catch up much faster. When your device has missed days that league mates simmed, it now saves a stretch of them together instead of one day at a time: in testing, 60 missed sim days went from about 13 seconds to 2 on a computer, and from about 49 seconds to 8 on a slower phone. The league comes out exactly the same.",
	},
	{
		n: 1333,
		date: "2026-12-09",
		text: "While auto play is on, the college Daily Schedule's row of dates now shows when each night will be simmed, like the other calendars: hover a date, or press and hold it on a phone. Dates only college plays on, like Thanksgiving, now count as a sim of their own, so the times shown after them on every calendar line up with when auto play really gets there.",
	},
	{
		n: 1332,
		date: "2026-12-09",
		text: "3D games run smoother, most of all condensed games and key plays. Before each jump to the next play, the players there are now worked out a little at a time in the game's spare time between frames, instead of all at once in the frame after the jump. That one frame used to stall the picture every few seconds. Players' movement also takes less work each frame, and nothing about how they look or move has changed.",
	},
	{
		n: 1331,
		date: "2026-12-09",
		text: "In 3D games, players' feet no longer flicker between walking forward, side-stepping and walking backward several times a second. Each player now keeps one way of stepping until he really changes direction, a quick look at the ball turns his head and shoulders instead of his whole body, and a pass thrown on the move no longer swings him round and straight back.",
	},
	{
		n: 1330,
		date: "2026-12-09",
		text: "Trade machine for league mates: on the Trade page with a league mate's team, check the players and picks you'd give up and offer them. Once they offer theirs, the game finds the most even deal it can from both offers, judged the way BBGM judges trades for each team. Nothing happens until both of you approve it.",
	},
	{
		n: 1329,
		date: "2026-12-09",
		text: "In 3D games the warm-up shooting shirts no longer make players look heavy. The shirt now lies close over the uniform like a real athletic shooting shirt, instead of standing a couple of inches off the shorts and flaring out from the waist down, and its bottom moves with the shorts under it.",
	},
	{
		n: 1328,
		date: "2026-12-09",
		text: "In 3D games a player taking a mid-range jumper or a floater no longer runs straight into the man guarding him and shoots over him. Like NBA shooters, he gets where he's going a beat early, then stops, steps aside or steps back into the shot, so he has room when he goes up.",
	},
	{
		n: 1327,
		date: "2026-12-09",
		text: "In 3D games the ball now spins the way the physics says it does. Off the rim it keeps the spin the iron gave it instead of snapping to a fresh backspin, carries it through the air, skids into a roll when it hits the floor, and turns smoothly into the rebounder's hands.",
	},
	{
		n: 1326,
		date: "2026-12-09",
		text: "In 3D games the warm-up shooting shirts are real cloth now, not painted onto the players' skin. The long-sleeve shirt is worn over the uniform and hangs over the shorts like a real shirt, with its own folds, a crew collar and the team's lettering printed on it, so it moves on top of the body instead of copying every bend of it.",
	},
	{
		n: 1325,
		date: "2026-12-09",
		text: "In 3D games, a turnover out of bounds now looks forced, the way real ones do. The man with the ball has a defender up on him when he loses it, and a bad pass goes to a teammate, with that teammate's defender in on it, and comes off his fingertips out of bounds. Players no longer throw it away to nobody or out over the sideline with an open lane to the rim.",
	},
	{
		n: 1324,
		date: "2026-12-09",
		text: "3D heads come in much sooner at the start of a game, and the game no longer stutters while they do. Faces are now drawn off to the side, one head at a time starting with the players on the floor and the referees, and the game only does the little that's left in its spare time between frames. In a test, the first 3D head was in within a second instead of 8, the starters and referees in about 3 seconds instead of 15, with about a quarter as many dropped frames.",
	},
	{
		n: 1323,
		date: "2026-12-09",
		text: "The All-Star game has its own look in real players leagues: the West and East wear the blue and red All-Star uniforms and play on the All-Star floor (the star-and-triangle wood with blue and red sides and ALL-STAR GAME at center court), every season. It comes with Team Info, so leagues get it the next time Team Info is applied or a new season starts.",
	},
	{
		n: 1322,
		date: "2026-12-09",
		text: "Power layups in 3D games look like the real thing. Players used to push the ball up from in front of their face with both hands; now they gather it low, rise with it up their shooting side and lay it in with one hand, the other arm up to shield it. Regular layups carry the ball up beside the head too, not across the face.",
	},
	{
		n: 1321,
		date: "2026-12-09",
		text: "In 3D games a missed shot no longer sits on the rim spinning. The ball now grips and rolls on the iron the way a real ball does, its backspin turns over when it hits, and a miss comes off the rim about as quickly as NBA misses do. Who gets the rebound and every result are the same as before.",
	},
	{
		n: 1320,
		date: "2026-12-09",
		text: "In 3D games players' shoulders move more like real ones. Below shoulder height the arm now swings on its socket while the shoulder blade stays on the back, so dribbling or swinging an arm no longer drags the upper back and folds the name and number on the jersey; the blade only turns up with the arm once it is raised overhead.",
	},
	{
		n: 1319,
		date: "2026-12-09",
		text: "Fans in 3D games now have faces like the players' 3D heads: real faces with beards, afros, fades, buzz cuts and long hair, instead of the same plain head on everybody. This covers the stands and the courtside seats. It costs nothing in speed or memory, because the crowd pictures are the same size as before.",
	},
	{
		n: 1318,
		date: "2026-12-09",
		text: "In 3D games players walk and jog more smoothly. A walking player's hips no longer drop and snap back up on every step, players moving at about a walk-or-jog pace no longer flick between walking and jogging every second, and changing from one to the other takes a step or two.",
	},
	{
		n: 1317,
		date: "2026-12-09",
		text: "Smoother 3D games on fast desktop screens (120 to 240 Hz). The work done between frames at the start of a game (drawing faces, building the crowd and players) used to run on every screen refresh, four times a frame on a 240 Hz screen; it now runs once a frame, and the opening animation is drawn at 60 like the game. The 3D log also says what held up any long frames.",
	},
	{
		n: 1316,
		date: "2026-12-09",
		text: "Game cards on Daily Schedule and playoff series pages no longer have records running under the line in the middle, on any screen size. A school's conference record sits under its record, and on narrower cards the chance to win goes under the spread.",
	},
	{
		n: 1315,
		date: "2026-12-09",
		text: "The top bar fits on smaller screens. On a phone the date, the season and the NBA/NCAA switch all show in full (the Sportsbook is in the menu under Stats). On narrower laptop and tablet windows the top menus switch to their short labels, like BBGM does, instead of cutting off the season.",
	},
	{
		n: 1314,
		date: "2026-12-09",
		text: "The latest BBGM updates are in. Player Ratings has All Seasons and Peak Season, and Team Stats has All Seasons, on the college side too. Free Agents has a Prev Team column. Any team's Dashboard (or any school's) opens from the team menu at the top. Past seasons show the contract a player had back then on his page, Roster, Player Bios and Player Ratings. During the draft a prospect's page has a Draft player button when you're on the clock. In God Mode you can reroll or clear this season's progs for one player (next to his Ovr) or for everyone (Danger Zone).",
	},
	{
		n: 1313,
		date: "2026-12-09",
		text: "In a shared league, Apply Team Info in League Settings works from any device, not just the one in charge of simming. Everyone gets the new names and looks, and a day simmed at the same moment keeps its results.",
	},
	{
		n: 1312,
		date: "2026-12-09",
		text: "In 3D games everybody is in his lane space at a free throw before the official hands the shooter the ball. Players no longer walk the last few feet along the lane while he's bouncing it, which happened most after and-ones.",
	},
	{
		n: 1311,
		date: "2026-12-09",
		text: "In 3D games a player with the ball no longer walks or dribbles out of bounds and plays on. After an offensive rebound or a catch near the baseline or sideline he stays inside the line, his dribble too, and when he moves with the ball he dribbles it instead of carrying it.",
	},
	{
		n: 1310,
		date: "2026-12-09",
		text: "Fixed a crash loading a 3D game on phones after watching another game or browsing lots of college schedules. A closed 3D game is now let go of completely instead of staying in memory, and team logos are no longer kept as large pictures after their outline check, so the next game starts with about the memory of a fresh page.",
	},
	{
		n: 1309,
		date: "2026-12-09",
		text: "Intrasquad scrimmages are now played in your team's practice gym instead of your arena: your court on the gym floor, your name, logo and title banners on its walls, the two squads' benches and a scorer's table along the far side, and the score up on the gym's scoreboard. No crowd, no pregame show and no crowd noise or music, just the game.",
	},
	{
		n: 1308,
		date: "2026-12-09",
		text: "College draft numbers now match everywhere. A player's projected pick is a mock draft down Draft Scouting's list: the players above him likely to go (50%+ odds) go first, so a #27 with everyone above him going is \"proj. pick 27\" on his page, on Draft Scouting, on his school's roster and on Stay or Leave. Before, it counted each player above by his odds, so it drifted a pick or more from the list. Players likely to go back to school have no pick in Draft Scouting's Proj column, and their page says where they'd go (\"pick 36 if he goes\"). 5th-years who won't make the draft class no longer show \"Draft odds: 100%\", and recruits on a mock draft are listed in Draft Scouting's class for the year their recruiting says.",
	},
	{
		n: 1307,
		date: "2026-12-09",
		text: "Smoother 3D games on phones. Players' close-up head detail now loads one head a frame after the picture is drawn, not three at once in the middle of it, which made brief hitches when the camera cut or zoomed in. With 3D Frame Rate on, the memory test that held games near 50 fps for about half a minute is gone, and the meter itself makes less work for the phone.",
	},
	{
		n: 1306,
		date: "2026-12-09",
		text: "The old Draft Prospect Reports are gone from every league that had them: the long scouting write-ups on prospects' and college players' pages, and the scouting report button on the draft-year Ratings row of players who've been drafted since. Season recaps, retirement pieces, draft class writeups and anything you typed yourself are kept.",
	},
	{
		n: 1305,
		date: "2026-12-09",
		text: "Draft Scouting now shows Ovr and Pot right after Age, so you see them without scrolling sideways, on phones too. Height, weight and the rest follow. If you had hidden or sorted columns on that page, they're back to the default once.",
	},
	{
		n: 1304,
		date: "2026-12-09",
		text: "With college on, push notifications no longer show college scores as \"??? 92-70 ???\". A pro bye day's notification is about the pro games again, led by the night's recap, and a date only college plays on sends no pro bye notices. Your own school's game (the one you coach or follow) now comes as its own notification, like your team's: \"No. 3 Duke (18-4) 82 @ North Carolina (15-7) 75\" with each side's top scorers. Each league mate gets these once they've opened the game after this update.",
	},
	{
		n: 1303,
		date: "2026-12-09",
		text: "Leagues that turned college on before today can fix their recruit stars with the new Fix Recruit Stars button in League Settings. It gives every player who was at a school when college arrived the stars of the new rule (about 30 five-stars a class, fewer among upperclassmen), and nothing else changes. In a shared league, the person in charge of simming presses it once and everyone gets the fix; the button goes away after that.",
	},
	{
		n: 1302,
		date: "2026-12-09",
		text: "College recruits now show the same overall, potential and NIL ask on the Recruiting page as on their player page and in the ratings popup. In a shared league the Recruiting page showed scouting guesses while the player page showed true ratings, and a school's Recruiting page showed what he'd ask of that school. Now every page shows what he asks of the school you coach or follow.",
	},
	{
		n: 1301,
		date: "2026-12-09",
		text: "Turning college on now gives each high school class about 30 five-star players, like real recruiting services, ranking the whole class together: real prospects, made-up players and the classmates already in the NBA. Before, every class got about 58 and nearly every real prospect was a five-star, so upperclassmen now have only a few left, as in real college basketball. Walk-ons no longer get stars, and Draft Scouting doesn't show stars any more (recruiting pages and player pages still do).",
	},
	{
		n: 1300,
		date: "2026-12-09",
		text: "In a real players league with college on, real draft classes no longer get made-up overseas players added when the draft starts. Every overseas prospect in a real class is a real one, as without college, and Draft Scouting's projections count on that. Made-up overseas players still join the classes past the real ones.",
	},
	{
		n: 1299,
		date: "2026-12-08",
		text: "CPU schools now retire jersey numbers like real college programs: for a national Player of the Year, All-Americans, conference Players of the Year, starters on title teams and long great careers, and for pro Hall of Famers who played there. Big programs set a higher bar and small schools honor their own greats, and it stays rare (about 7 a year across all schools). Retired numbers show on the school's History page and in the news, and nobody at that school wears the number again.",
	},
	{
		n: 1298,
		date: "2026-12-08",
		text: "With college on, the high school players who won't make the pros now start a little worse (about 4 overall), so a pro league with college stays about as deep as plain BBGM: after ten seasons it has about as many 60+ players as one without college (it had over a third more). Stars are unchanged, big programs still beat small ones as often, and college game stats were retuned to stay matched to real D1 (points, shooting, threes, free throws, and top scorers' numbers).",
	},
	{
		n: 1297,
		date: "2026-12-08",
		text: "The stats popup (the bar chart icon next to a player's name) now shows college players' real college stats instead of all zeros: this season's on school rosters and Player Stats, and his college numbers for draft prospects on Draft Scouting and the Draft page. A pro who went to college shows his college numbers when you're on the College side.",
	},
	{
		n: 1296,
		date: "2026-12-08",
		text: "College players in their 5th year now show a Mood too: 0%, out of eligibility, on their player page and their school's roster.",
	},
	{
		n: 1295,
		date: "2026-12-08",
		text: "Team logos no longer disappear on their own team color. A logo drawn in its team's color (Temple's red T, UCLA's blue script, Indiana's crimson IU) now gets a thin white outline wherever it sits on that color: the score bugs on every network, the 3D opening balls and matchup bars, the top bar of a live game, Daily Schedule cards and the playoff series and rivalry headers. Logos that already stand out are left as they are.",
	},
	{
		n: 1294,
		date: "2026-12-08",
		text: "College players now have the same Mood button pros do, on their player page and in a Mood column on every school's roster (where the Return column was). Tap it to see why he'd leave or stay (playing time, a bigger stage, losing, his draft stock) and his odds of returning to his school. Stay or Leave shows the same mood.",
	},
	{
		n: 1293,
		date: "2026-12-08",
		text: "With college on, a player's College link (his page, Player Bios, Relatives, Draft History) opens that school's History page. Colleges that aren't schools in the league still open Best Players From, where players who haven't played a game yet no longer show a best season of \"0\" with team \"???\".",
	},
	{
		n: 1292,
		date: "2026-12-08",
		text: "College conferences in the Team Info file now go by the names people use: SEC, ACC, A-10, WCC, MVC, C-USA, MAC, UAC, SWAC, MEAC, CAA, NEC, OVC and SoCon (Big Ten, Big East, Sun Belt and the rest stay as they were). Press Apply Team Info in League Settings to get them in a league you already have.",
	},
	{
		n: 1291,
		date: "2026-12-08",
		text: "League Settings, Auto-Save Replays: a Match box scores button (Pro and College) copies what Save Old Box Scores keeps, with the same seasons. All games checks every team, Finals checks all playoff games, statistical feats and clutch plays check Feats & game winners. Games with notes have no replays. It's a one-time copy, so changing box scores later doesn't change replays.",
	},
	{
		n: 1290,
		date: "2026-12-08",
		text: "Draft Scouting now shows one draft class at a time, picked from a year dropdown, with much more on each prospect: height, weight and country, his school, conference, class and recruiting stars, his draft odds and projected pick (coming class), every rating, and his college stats this season (points, rebounds, assists, shooting, PER and more). The # and Name columns stay put when you scroll sideways on a phone. The Global Settings option for it is gone.",
	},
	{
		n: 1289,
		date: "2026-12-08",
		text: "On a school's roster page, the Top 25 label (AP Top 25 with a College Info file) now links to the Top 25 poll, like the Power Rankings link under it.",
	},
	{
		n: 1288,
		date: "2026-12-08",
		text: 'Every college offseason move is now in Transactions, the News Feed and the player page: players who come back to their school are re-signed for their NIL ("re-signed G John Smith for $1.4M NIL through 2028"), players who leave enter the transfer portal, schools that let a player go release him, walk-ons are signed, and transfers who find no school are noted. Signings show the season their NIL runs through too.',
	},
	{
		n: 1287,
		date: "2026-12-08",
		text: "College 3D game intro: each school's record now shows its conference record in parentheses, \"14-2 (5-0)\", instead of the conference's name, on the opening card, the matchup bar and the network bars. Before conference play it's just the record.",
	},
	{
		n: 1286,
		date: "2026-12-08",
		text: "College: high schoolers no longer commit to a school the moment a league starts. Like real high schoolers, they're recruited with their class and show no college until they sign. On Draft Scouting, the future classes now lead with each player's projected draft-day ovr, with today's in parentheses, so all three classes can be compared side by side.",
	},
	{
		n: 1285,
		date: "2026-12-08",
		text: "College: a new league's first high school class no longer comes up short of scholarships. Starting rosters now graduate as many players after the first season as later seasons do, so about 300 more of that first class sign (the same 3 in 4 as every class after it).",
	},
	{
		n: 1284,
		date: "2026-12-08",
		// (Was a Global Settings option; now the page itself, 1290.)
		quiet: true,
		text: "Draft Scouting can show one draft class at a time, picked from a year dropdown, with much more on each prospect: height, weight and country, his school, conference, class and recruiting stars, his draft odds and projected pick (coming class), every rating, and his college stats this season (points, rebounds, assists, shooting, PER and more). Turn it on in Global Settings > Draft Scouting > One class, full detail.",
	},
	{
		n: 1283,
		date: "2026-12-08",
		text: "Conferences are listed A to Z everywhere: the conference dropdowns on Daily Schedule, Standings, Roster Continuity and Head-to-Head, Manage Conferences, a school's conference picker, Team Records by conference, and each conference's awards and best record on the Season Summary.",
	},
	{
		n: 1282,
		date: "2026-12-08",
		text: "Every college player's recruiting and transfer portal history is now saved on him for good, year after year, and shown in a Recruiting History section on the college side of his player page: his rank, stars and ask, every school after him with its offer and official visit, his commits and decommits by week, where he signed and for how much, and for a transfer, the school he left and why. Players from before today get what was already known (stars, schools, transfers). The Draft Class Writeups use it too.",
	},
	{
		n: 1281,
		date: "2026-12-08",
		text: "Draft Prospect Reports (AI) are gone from Draft Scouting and History: with college on, a prospect's college pages already show who he is. The AI Draft Class Writeups on Draft History now give the AI each pick's whole college career: every school and its conference, his line each season and in the postseason, how his school did (record, final Top 25 rank, conference tournament, tournament seed and how far it went), college awards, best games, transfers, recruiting stars, NIL, and when he left for the draft.",
	},
	{
		n: 1280,
		date: "2026-12-08",
		text: "High schoolers already committed to a school (the younger draft prospects sent to college when it started) now open their college profile from Draft Scouting and everywhere else: their school, Class: HS with their recruiting stars, and their NIL, instead of a pro Draft Prospect page with Undrafted and Salaries. Loading a league file also keeps their ratings dated right.",
	},
	{
		n: 1279,
		date: "2026-12-08",
		text: "A college player's Gear preview now shows him in his school's real uniform, home and road, the same one he wears in 3D games. Before, it showed a made-up maroon and gold kit with yellow shoes.",
	},
	{
		n: 1278,
		date: "2026-12-08",
		text: "Save Old Box Scores and Auto-Save Replays have a new row in their College boxes: Top X prospects' games. Pick how many (10 to start) and every game of the schools with one of the best college prospects on the scouts' board (Draft Scouting's order, that week) is kept, for its own number of seasons like any other row.",
	},
	{
		n: 1277,
		date: "2026-12-08",
		text: "Starters graphics before a 3D game: each player's headshot is now framed the way ESPN frames theirs. Every head is the same size whatever the player's height, the chins line up, each face is centered over its name, and the whole head shows with the neck and the top of the jersey over the bar instead of being cut off at the mouth. Players shown with their drawn face are framed the same way. In a college league you already have, press Apply Team Info in League Settings to get ESPN's exact framing.",
	},
	{
		n: 1276,
		date: "2026-12-08",
		text: "3D jerseys: the number on a player's back sits right under his name now, like on a real jersey, instead of down by his waistband. Single-digit numbers are the same height as two-digit ones, long names still curve around the number, and jerseys without names (or with a word like FALCONS in its place) keep the number just under it. The chest number also sits a little closer under the team name.",
	},
	{
		n: 1275,
		date: "2026-12-08",
		text: "Save Old Box Scores in League Settings now works like Auto-Save Replays: a Pro box and, with college on, a College box, each with the kinds of games (all games, your team's, notes, playoffs, conference tournaments, the national tournament and more) and every team or school to check. Every checked row, in both settings, can have its own number of past seasons to keep; leave it blank to keep them all (for replays, blank keeps a replay as long as its box score). A replay kept longer keeps its box score with it. College Box Score Seasons Kept is now the College box's All games row.",
	},
	{
		n: 1274,
		date: "2026-12-08",
		text: "College: computer schools now recruit like real staffs. They hold scholarships for better recruits they're likely to land instead of taking whoever commits first, drop a weaker commit when a clearly better player wants in, and a full roster can release its weakest player for a much better transfer. A portal bug that made most schools look full is fixed too, so nearly every transfer now picks a school during the portal instead of being dropped somewhere when it closes.",
	},
	{
		n: 1273,
		date: "2026-12-08",
		text: "College on the real calendar: a date when only college plays (the All-Star break, Thanksgiving, Christmas Eve) is now a day of its own. One day from the Thursday before the All-Star game goes to Friday's college games, then Saturday's, then Sunday's All-Star game, and the date no longer jumps past college games still to play. Before, those games waited and were played with the pros' next night.",
	},
	{
		n: 1272,
		date: "2026-12-08",
		text: "3D games: hands now hold the ball at its surface instead of sinking into it. Palms sit on the ball, fingers and thumbs wrap round it, and a hand coming off the ball no longer passes through it, on jump shots, layups, dunks, passes and holds.",
	},
	{
		n: 1271,
		date: "2026-12-08",
		text: "College recruiting pages cleaned up. Recruiting and the Transfer Portal now fit on a laptop screen with the Negotiate and Offer buttons in view (they were cut off on the right). On phones, Recruiting shows where you stand, your shot and the buttons first again, your list puts each player's priority and standing on a line under his name, and Stay or Leave shows mood, ask and the buttons first. After the last recruiting week the page says signing day is at the draft. A player in the portal's page now says Transfer Portal instead of his old school. Recruits who sign with you after the portal closes now show in your recruiting updates. Before it opens, Stay or Leave points you to your roster's odds of each player coming back.",
	},
	{
		n: 1270,
		date: "2026-12-08",
		text: "College games on ESPN, SEC Network and ACC Network now open with the networks' real lead-in graphics: the matchup bar with each school in its ESPN color, the network's mark in the middle, the building and town under it and the event's name over it when it has one, then each side's starting five with their numbers, classes and heights. SEC Network and ACC Network games also have their own score bug, ESPN's with the network's mark under the clock. In a league you already have, press Apply Team Info in League Settings to get them.",
	},
	{
		n: 1269,
		date: "2026-12-08",
		text: "College: every school's pages now have a Recruiting link, next to Schedule and Transactions. It opens that school's recruiting: the players it's after and where it stands with each (\"1st of 4\", \"2nd of 3, UK leads\"), its commits and class rank, and how many it leads for. The Recruiting page also has a school dropdown, so you can look at any school's recruiting from there too.",
	},
	{
		n: 1268,
		date: "2026-12-08",
		text: "College recruits no longer come with a high school. The High School column is gone from the Recruiting page and the High School line from player pages, for made-up recruits and real high schoolers alike. Recruits still show their hometown.",
	},
	{
		n: 1267,
		date: "2026-12-08",
		text: "College Team Stats opens in about a second instead of five during the season. And on Best Players From a country, picking another country now shows that country's players (the list used to stay on the first one).",
	},
	{
		n: 1266,
		date: "2026-12-08",
		text: "3D college: the 2026 NCAA Tournament sites have their real floors from that March, each site's own colors and hosts, and a site's floor changes between its two game days like the real ones: FIRST ROUND on the ends, then SECOND ROUND; SWEET SIXTEEN, then ELITE EIGHT.",
	},
	{
		n: 1265,
		date: "2026-12-08",
		text: "College: your school's Team Finances now has the pros' salary table. Next season's column shows what each returning player would ask to come back (his Stay or Leave ask once that's open), and the same two checkbox columns pros have let you pick who you plan to bring back: tick a player and his NIL for next season counts in the totals and Under Budget. Offers out to recruits count too unless you untick them.",
	},
	{
		n: 1264,
		date: "2026-12-08",
		text: "College recruiting: a committed recruit's odds now match his commitment. His school shows his real chance of staying, 100% unless another school is far enough ahead to flip him before signing day, and a school with no scholarships left shows 0% (hover for why). Before, a recruit committed to one school could show 1% there and 89% at a school that had no room for him. The schools after him are listed most likely first.",
	},
	{
		n: 1263,
		date: "2026-12-08",
		text: "College: Draft Scouting's future classes now show each prospect's ovr today with his projected ovr on draft day under it in parentheses, like \"36 (40)\", so a class compares with what a pro league lists for its prospects. The coming draft's class shows one number, since its draft is this season.",
	},
	{
		n: 1262,
		date: "2026-12-08",
		text: "College: Draft Scouting now lists high school seniors in the draft class they're projected to leave college for. The phenoms being recruited (Tyran Stokes, Bruce Branch, Caleb Holt and the best made-up recruits) show up in next year's class as projected one-and-dones, where before that class had none of them until they enrolled. Importing a league file with college on no longer fills the next three draft classes with made-up prospects.",
	},
	{
		n: 1261,
		date: "2026-12-08",
		text: "3D college games: the camera now stays centered on the handshake line after the final horn. It shows the whole line as it forms, then moves in on the middle where the hands are shaken. It no longer drifts to the ball or to the five who were on the floor while the rest of the line is cut off at the edge.",
	},
	{
		n: 1260,
		date: "2026-12-08",
		text: "College players now wear jersey numbers, picked the way the pros pick theirs: a player keeps his number when he joins a school if no teammate wears it, and the 3D game shows it with his name on the back, in the starters' intros and on his player page. College headshots now wear the school's real jersey when its Team Info has one, the same way pros' do.",
	},
	{
		n: 1259,
		date: "2026-12-08",
		text: "College: more fixes for turning college on in a league already under way. High school recruits no longer jump about 4 ovr the moment it's turned on mid-season, players past college age (like a 29-year-old whose real college days are long over) stay draft prospects instead of joining a college roster, and a college player's chance of declaring for the draft is now worked out at the age he'll be on draft day, not his age today.",
	},
	{
		n: 1258,
		date: "2026-12-08",
		text: "College injuries now heal by the day, the way pros' do, instead of one game at a time for each game the school plays. An injury that keeps a pro out three weeks now keeps a college player out three weeks too (about four of his school's games instead of ten), and it shows the days left and the games they cover, like \"9 days (3 games)\". College injuries also heal over the offseason now, as pros' do, instead of carrying into next season.",
	},
	{
		n: 1257,
		date: "2026-12-08",
		text: "College: draft prospects no longer lose growth when the schools arrive. Turning college on (or starting a league with it) was taking up to four years of development off prospects who moved to college, real and made-up (AJ Dybantsa went from 53 ovr to 38 and fell out of the top of the 2026 draft), which reshuffled the 2026 and 2027 classes. They now keep their ratings, so Draft Scouting right after turning college on matches the pro league's, and college players are valued at their real age. Turning college on in the last days of the regular season no longer gets stuck catching up.",
	},
	{
		n: 1256,
		date: "2026-12-08",
		text: "College: Realistic Faces now work for college players and high school recruits the way they do for pros, at their own ages. A recruit is drawn as an 18-year-old, and every preseason his face gets a year older, so facial hair comes in through college the way it does for young pros. Players already in college when the schools arrive look their age, so a senior no longer has a freshman's face.",
	},
	{
		n: 1255,
		date: "2026-12-08",
		text: "With Smart CPU on, CPU schools now decide game by game whether a hurt player plays through his injury, the way the pro teams do, by what the game is worth to them. In the NCAA Tournament a star with a game or two left usually plays. In a November game, or for a school whose season is already settled, he usually sits. A school sure of an at-large bid rests its hurt players in its conference tournament, while a one-bid league's team plays them. NIT teams rest them.",
	},
	{
		n: 1254,
		date: "2026-12-08",
		text: "Pro pages no longer count college players who never reached the pros (seniors who didn't make a draft class, players who quit school) as retired pros. The pro Season Summary's Retired Players, the Most lists like the Hall of Good, Draft Classes, Milestone Watch and a player's All-Time Ranks now have only the pro league's players, and a pro's college seasons no longer count toward his pro career there.",
	},
	{
		n: 1253,
		date: "2026-12-08",
		text: "College: starting the regular season is about a second faster (about a quarter of the wait). Each college player's NIL for the season is now saved with his preseason update, instead of every college player being saved again when the season starts.",
	},
	{
		n: 1252,
		date: "2026-12-08",
		text: "College awards, statistical feats and the College Hall of Fame now run on the same code as the pros'. College awards are voted with the same formulas as pro awards (Player of the Year like MVP, All-America like All-League), feats use the pro marks scaled to a 40-minute game, and the College Hall of Fame uses the pro Hall of Fame measure on a college career, about three players a year.",
	},
	{
		n: 1251,
		date: "2026-12-08",
		text: "College: the college side's Power Rankings (KenPom with the real-names file) is now the pros' Power Rankings page with the college numbers as extra columns, and its season menu lists college seasons. The Top 25 and the Projected Bracket read schools the same way the pro pages read teams. Tools > Speed Log is just the log now: Copy log and Clear.",
	},
	{
		n: 1250,
		date: "2026-12-08",
		text: "3D: cornrows look like real cornrows now. The braids are thicker, rounder and close together, with only a narrow part of scalp between rows, and they run all the way from the hairline to the nape instead of leaving the top of the head bare.",
	},
	{
		n: 1249,
		date: "2026-12-08",
		text: "College: Recruiting, the Transfer Portal and Stay or Leave are now the pro Free Agents and Re-sign Players pages with college columns (stars, home, NIL asking price, draft chance, mood). Your recruiting list sits in a panel above the one table, Show suggested targets is a button, and the table's own filters do the rest. Offers to recruits and NIL for returning players are made in the same negotiation window as a pro contract.",
	},
	{
		n: 1248,
		date: "2026-12-08",
		text: "College history pages now run on the same code as the pro ones. Season Summary has the pro layout (the best conference records under the champion, the awards beside them) and lists the season's departures, the players whose college careers ended, where the pros list retired players; its links go to the college Award Races and Edit Award Winners. League History takes the national champion and runner-up from the tournament bracket, with their seeds. A school's Team History shows retired jersey numbers like a pro team's, and \"With you as coach\" for the seasons you coached it. Player Graphs on college players now offer shot locations and game highs too.",
	},
	{
		n: 1247,
		date: "2026-12-08",
		text: "College: Notes has a college side, like the other college pages. Its Players, Teams and Games tabs list your notes on college players, school seasons and college games, and the pro side's Notes lists only pro ones. On two schools' Rivalry page, a postseason meeting opens its box score, or its own tournament's page. A school's Rotation page and Roster buttons now run on the same code as a pro team's, and a school's coach can set its rotation in a league where he only watches the pros.",
	},
	{
		n: 1246,
		date: "2026-12-08",
		text: 'College news now uses the same news types as the pros: recruits and transfers are signings, leaving for the draft is draft news, and college awards, feats and the College Hall of Fame are award and feat news, so the News Feed\'s filters treat them like pro news. On the college Transactions page, Recruits and Transfers are now one "Signed" filter, and "Left for Draft" is now "Draft". The college ticker and the college stops in the Play menu run on the pros\' own code too. College news in existing leagues is converted the first time they\'re opened.',
	},
	{
		n: 1245,
		date: "2026-12-08",
		text: "3D: on the way back after a change of possession, defenders give ground the way NBA defenders do. The man guarding the ball handler now drops well back of him in the open floor instead of riding his hip the length of the court, and defenders turn back and forth far less on the way down.",
	},
	{
		n: 1244,
		date: "2026-12-08",
		text: "College: watching or simming one college game now runs on the same code as a pro game. In a shared league everyone else is offered the game to watch along live, like a pro game, and during a live college game a player's stats popup shows his numbers from before tip-off, not the final ones.",
	},
	{
		n: 1243,
		date: "2026-12-08",
		text: "College standings now run on the same code as the pro standings. Schools in a conference still go by conference record, and ties are broken the way the conferences do it: games between the tied schools, then record against the schools above them from the top down, then overall record, efficiency margin and a coin flip. College standings now have the Tiebreaker column with the list of tiebreakers under the table, Last 10 and strength of schedule, and the school you coach or follow is highlighted. A school's place on its roster page, the Dashboard, the Daily Schedule standings and the conference tournament seeds all come from that same order.",
	},
	{
		n: 1242,
		date: "2026-12-08",
		text: "College: your school's roster now shows each player's chance to go pro this year (Draft) and his chance to be back next season (Return), all season until the transfer portal opens. Once Stay or Leave is open they follow what you've done there.",
	},
	{
		n: 1241,
		date: "2026-12-08",
		text: "College player pages now run on the pro player page itself. On the college side his stat tables add a row for each school he played for under Career, like a pro's teams, and you can tap seasons to total them. His college Game Log lists only his college seasons and shows the school he played for that season, with that season's line, at the top.",
	},
	{
		n: 1240,
		date: "2026-12-08",
		text: "College: following without coaching a school, the Recruiting page now shows the whole high school class (or the transfer portal in the offseason): every recruit, which school leads for him or where he committed, and the odds for each school on his page. Only the moves that need a school are left out. Recruits also show a projected draft year when a mock draft has him: the draft he's most likely to go in and about where, on the Recruiting page and his player page.",
	},
	{
		n: 1239,
		date: "2026-12-08",
		text: "College games are now played by the same day loop as pro games: each day's college games are played as part of that day, before it ends. With the Real Calendar on, news from a college game is dated to the night it was played. In shared leagues, a college game a league mate already played on their own device is never played a second time.",
	},
	{
		n: 1238,
		date: "2026-12-08",
		text: "College NIL money now matches real life (2026-27): blue bloods like Kentucky pay $20-30M a season, the best players about $6M, power-conference role players around $1M, mid-majors $2-4M a roster and low-majors about $1M. NIL budgets and school finances follow the salary cap, so they stay right over decades. On the Recruiting page a player's ask is what a program your size pays him. Leagues already running get the new money at their next college day.",
	},
	{
		n: 1237,
		date: "2026-12-08",
		text: "College: you can follow any school at any time, but coaching works like BBGM's Switch Team. If you're following and not coaching, only the five worst schools will hire you (listed first under \"Hiring a coach\" in Tools > Switch School), plus your own old school, which always takes you back. God Mode lets you coach any school. The first school you pick on a device is still a free choice, like a new league's team. Job offers and firing work as before.",
	},
	{
		n: 1236,
		date: "2026-12-08",
		text: "A school's Schedule page now runs on the same code as a pro team's. Each upcoming game shows the opponent's top two players, as on a pro schedule, and the box score arrows and game lists follow the order games were played, so early-season tournament games no longer show up out of order.",
	},
	{
		n: 1235,
		date: "2026-12-08",
		text: "College games are now saved by the same code that saves pro games. A college player's injuries show in the Injuries table on his player page, a long one can cost him some speed, jumping and endurance like a pro's, and with Stop On Injury on, a long injury at your school stops the sim. College injuries still stay out of the news.",
	},
	{
		n: 1234,
		date: "2026-12-08",
		text: "College Dashboard now runs on the pro dashboard's own code with your school in it. It looks the same, and it no longer works out the whole projected bracket every time it opens.",
	},
	{
		n: 1233,
		date: "2026-12-08",
		text: "College tournaments (the NCAA, the NIT, conference tournaments and early-season events) now move from round to round with the same code as the pro playoffs. What you'll see: after the first round, the better seed is listed first in each game on the bracket pages, as in the pro playoffs. The Full Bracket still lays each game out the way a printed bracket does.",
	},
	{
		n: 1232,
		date: "2026-12-08",
		text: "College: watching or simming one college game now plays just that game, as it does for a pro game. The rest of that night's games stay on the schedule and play with the day, so the college Daily Schedule's Today stays on the day the top bar shows and Yesterday is the day before.",
	},
	{
		n: 1231,
		date: "2026-12-08",
		text: "College games now get their schools ready the same way the pros' games get teams ready. If you coach a school, its Roster page has Play Through Injuries like a pro team's (Regular Season and Postseason) and its games follow it. Computer schools play through minor injuries in the conference tournaments, the NCAA and the NIT, as CPU teams do in the playoffs. A school with more than 15 players lets the least valuable go before its next game, and one with fewer than 13 adds walk-ons.",
	},
	{
		n: 1230,
		date: "2026-12-08",
		text: "3D games: the opening of the pregame show plays smoothly on phones. The arena now gets ready behind it once both teams' logos are up, instead of freezing the balls as they fly in, and the starters' pictures no longer cause a hitch partway through the show.",
	},
	{
		n: 1229,
		date: "2026-12-08",
		text: "College in shared leagues: when someone else is in charge of simming, you can still watch or sim tonight's game of the school you coach or follow from the college Daily Schedule, the same way you can your own team's game in the pros. Just that game is played; the rest of its night goes with the day.",
	},
	{
		n: 1228,
		date: "2026-12-08",
		text: "College and the pros now share one offseason. The college season ends with the pro regular season, and while only the pros are playing the college side's top bar says \"Waiting on NBA Finals\". Stay or Leave opens when the Finals end, alongside the draft lottery: every returning player decides then whether he comes back, enters the transfer portal or goes pro, and when you offer NIL to a player going pro he answers right away, like a re-sign. Testing the waters and the combine are gone. Going on to the draft opens the transfer portal, which runs through free agency, and Stay or Leave is only in the menu while it's open.",
	},
	{
		n: 1227,
		date: "2026-12-08",
		text: "College: Coach and Follow can be switched any time on Tools > Switch School. Following the school you coach hands it to the computer, and you can go back to coaching it whenever you like; coaching a different school still takes a job offer or God Mode. If you picked Coach by mistake, switching to Follow that same season leaves no trace. The school you follow is now highlighted like your own on the Top 25, Power Rankings, League Leaders, brackets and schedules.",
	},
	{
		n: 1226,
		date: "2026-12-08",
		text: "College standings: each conference now has a place column, 1 to 16 in the SEC, and it's the seed that school gets in its conference tournament. Schools are ordered by conference record with the real tiebreakers (games against each other, then records against the teams at the top), and the Top 25 rank sits beside the school's name. Conference records start once league play does, around New Year's for most conferences.",
	},
	{
		n: 1225,
		date: "2026-12-08",
		text: "Leagues with college: sons and brothers of past players show up in draft classes as often as they do without college again (only the overseas prospects were getting them), and a father is now always a player who went on to the draft, not someone whose career ended in college. Leagues with more draft rounds or forced retirement no longer get extra pro-level players out of college each season: the extra prospects are fringe players, as in a league without college.",
	},
	{
		n: 1224,
		date: "2026-12-08",
		text: "New real players leagues with college now start with College Replaces Real Draft Classes on, so real prospects declare for the draft like everyone else instead of every player in the real class showing 100%. To keep the real classes, switch it off in Customize Settings (Draft) when you make the league, or later in League Settings.",
	},
	{
		n: 1223,
		date: "2026-12-08",
		text: "College: Draft Scouting, a player's draft odds and projected pick now all come from the same board, your scouts' ratings, and that board is what players go by when they decide to declare, until teams tell them otherwise at the combine. Scouts also get a better read on a player every season he's in college, so seniors' ratings are close to the truth and freshmen are still a guess. Fifth-year players and prospects already in the draft show 100%.",
	},
	{
		n: 1222,
		date: "2026-12-08",
		text: "3D games: a player with the ball who is going to pass it no longer drives into the lane early and then dribbles back out before passing. He waits and attacks in the last second or so before the pass, the drive and kick, the way NBA players do.",
	},
	{
		n: 1221,
		date: "2026-12-08",
		text: "College Dashboard now has the Calendar the pro one has: your school's month with its results and games to come, TV logos when your league has college networks, and Full Calendar opening the school's Schedule. Its rank line reads like the pros' (no conference record after it), a projected conference tournament no longer shows as a matchup box before the real one starts, and your school's news counts extra in League Headlines like your pro team's does.",
	},
	{
		n: 1220,
		date: "2026-12-08",
		text: "College: from the 2026-27 season the NIT is 24 teams, as the real one. The first four left out of the NCAA Tournament are the top seeds, the top 10 conferences get a bid (the ACC and SEC two), regular season champions ranked in the top 125 get in, and the rest are at-large. Seeds 1-8 wait for the winners of eight first round games, every round but the final is on campus, and the final is the Sunday of Final Four week. Seasons before 2026-27 keep the 32-team NIT.",
	},
	{
		n: 1219,
		date: "2026-12-08",
		text: "College: during the national tournament, tapping it in the top bar opens the region of the school you're looking at, or the Full Bracket if that school isn't in the field (and once the regions are decided). It used to open the first region every time.",
	},
	{
		n: 1218,
		date: "2026-12-08",
		text: "College: a player's draft odds (on his page, and the Draft column on Stay or Leave) now open Draft Scouting on the class of the draft he's projected for, switching you to the Pro side.",
	},
	{
		n: 1217,
		date: "2026-12-08",
		text: "College standings are a page per conference now, picked from a Conference dropdown next to the year, instead of every conference on one long page. Standings opens the conference of the school you're looking at (or yours), and a school's record on its roster, history and elsewhere opens its own conference's standings for that season.",
	},
	{
		n: 1216,
		date: "2026-12-08",
		text: "College games were checked against every real 2025-26 Division I team and player, and fixed where they were off. Free throws now follow a player's FT rating the way they do in the pros: a 53 FT shooter makes about 80% instead of 95% or more, and college shoots 72% from the line like real D1. Teams also get to the line about 20 times a game instead of 16, block about 3.4 shots a game instead of 1.8, and assist on 53% of baskets instead of 60%. Rebounds and assists are spread across a roster like real teams (no more 13-rebound centers next to 1-rebound guards), and stars play a few more minutes. Games already played keep their stats.",
	},
	{
		n: 1215,
		date: "2026-12-08",
		text: "College: the top bar follows the school you're looking at. It says Regular season until that school's conference tournament starts, and tapping Conference tournaments opens that school's conference bracket, as does Conf Tournaments in the menu. Every conference's tournament is in the dropdown at all times: one that hasn't started shows its projected bracket and the day it starts. Conference tournament brackets show each school's conference record after its overall record.",
	},
	{
		n: 1214,
		date: "2026-12-08",
		text: "Rating colors follow the Pro/College switch at the top: with the pros selected, every green and red is on the pro scale, college players included (Draft Scouting, ratings popovers, player pages). With college selected, everything is on the college scale.",
	},
	{
		n: 1213,
		date: "2026-12-08",
		text: "Turn On College in a real players league now lets the draft classes run free: real prospects go to college and progress, declare and transfer like everyone else. (League Settings, College Replaces Real Draft Classes, turns on with it and can be switched back.)",
	},
	{
		n: 1212,
		date: "2026-12-08",
		text: "The Log button is gone from the top bar. Its Copy log is now under Tools > Speed Log, in leagues with college on.",
	},
	{
		n: 1211,
		date: "2026-12-08",
		text: 'Shared leagues: a device that isn\'t in charge of simming no longer shows "Auto play is off" with no countdown after you refresh it while the game is open in another tab. Every tab now shows the real auto play schedule and the timer at the top.',
	},
	{
		n: 1210,
		date: "2026-12-08",
		text: "3D games: the pass that sets up a shot no longer goes right through a defender. As it comes, the passer and the shooter move to open the way between them, the way NBA players do, so passes into a shooter are thrown with a defender in the lane about as often as in real games instead of half again as often.",
	},
	{
		n: 1209,
		date: "2026-12-08",
		text: "3D games make far less throwaway memory on phones. The pregame show's close-ups were rebuilding every player from scratch each frame, and now they don't; players' fingers and a few other things worked out every frame are reused instead of remade; heads of players off camera go to the graphics card ahead of time. Nothing looks different; it's to keep iPhones smooth through a whole game.",
	},
	{
		n: 1208,
		date: "2026-12-08",
		text: "3D games: a player cutting to the rim now catches the pass on the move, farther out, and goes straight in, instead of stopping to catch it near the basket and walking the last steps. Shooters off a pass catch and let it go in an NBA rhythm (about 0.8 s on a catch-and-shoot three) instead of holding it a beat too long.",
	},
	{
		n: 1207,
		date: "2026-12-08",
		text: "Realistic Draft Prospects now works with college on. It shapes high school recruits as they're made, with skills spread out and paired like real pros', so the classes that come out of college look like the ones it makes without college. A player's ratings never jump when he declares. Specialized Draft Prospects shapes recruits the same way.",
	},
	{
		n: 1206,
		date: "2026-12-08",
		text: "3D games use about 70 MB less memory on phones. Players' heads keep their finest detail on the graphics card only while they're seen up close, and the scratch pictures each face is drawn from are cleared right away. Nothing looks different; it's to keep iPhones from slowing down or reloading mid-game.",
	},
	{
		n: 1205,
		date: "2026-12-07",
		text: "College games on ESPN: the score bug now glows in each school's own color the way ESPN shows them (Wake Forest gold, Louisville red), not the same blue on both sides, and the tops of the scores and clock aren't cut off anymore. In a league you already have, press Apply Team Info in League Settings to get it.",
	},
	{
		n: 1204,
		date: "2026-12-07",
		text: "New College Real Player Determinism setting (League Settings, College). At 0% college progs are random. At 100% real players reach their real draft ratings at the age they were really drafted.",
	},
	{
		n: 1203,
		date: "2026-12-07",
		text: "3D games: the defense guards the man with the ball. His defender no longer drifts off and stays off while he holds it out top. With the ball 22-30 ft from the rim in the half court, the man with it had nobody within 8 ft 26% of the time; now 17% (NBA 13%), and once he has held it a second and a half, 4% (NBA 7%).",
	},
	{
		n: 1202,
		date: "2026-12-07",
		text: "League Settings: Apply School Info is gone. Apply Team Info now does both, the pro teams and, in a league with college, the schools and conferences too.",
	},
	{
		n: 1201,
		date: "2026-12-07",
		text: "Real players leagues with college: in a year whose draft class is real, made-up college players no longer declare. They stay in school, and only made-up seniors finish their careers.",
	},
	{
		n: 1200,
		date: "2026-12-07",
		text: "Real players leagues with college: every player in this year's real draft class now shows 100% to declare on his player page and in Draft Scouting.",
	},
	{
		n: 1199,
		date: "2026-12-07",
		text: 'College player pages: a ranked school now reads "#17 BYU Cougars" at the top, and the rank and school name are one link to the school\'s roster.',
	},
	{
		n: 1198,
		date: "2026-12-07",
		text: "Turn On College in the middle of the season now plays the college season so far in every league. In a league without this season's box scores it left every school at 0-0.",
	},
	{
		n: 1197,
		date: "2026-12-07",
		text: "College: leaving for the draft is now a stay-or-leave decision on the Stay or Leave page. A declared player's mood shows his draft stock against his reasons to stay (his priorities, age, minutes, NIL, a title shot, an injury, family) and his odds of coming back. He's either going pro or testing the waters, and when the pros reach their second round he hears at the draft combine where teams really have him, which can move him up or down. You can offer him NIL any time before the withdrawal deadline, when the pro playoffs end, and he answers then. A projected lottery pick still goes about 99 times in 100; a pitch mostly sways late first-rounders and second-rounders, as in real life.",
	},
	{
		n: 1196,
		date: "2026-12-07",
		text: "3D games: the defense rotates to shooters. When a three is about to go up and the shooter's own defender is still far off him, the nearest teammate now runs out at him the way NBA help does in real tracking, instead of watching. Open threes (nobody within 6 ft) went from 40% to 37% (NBA 33%).",
	},
	{
		n: 1195,
		date: "2026-12-07",
		text: "Auto Play Schedule: the list no longer ends at a ready-up. The ready-up line stays where the league stops, and the sims after it are listed with the times they'd have if everyone readied up right away. Auto play still waits there for everyone, like before.",
	},
	{
		n: 1194,
		date: "2026-12-07",
		text: "College in a real players league: a real prospect who's still in high school when college starts shows no college until he commits. He's recruited with his high school class like everyone else, in place of a made-up recruit, and plays wherever he signs, so in a league from 2000 Carmelo Anthony might end up at Kentucky instead of Syracuse. He still goes to the draft in his real year. Today's real high schoolers are recruited the same way, and players already in college when it starts stay at their real schools.",
	},
	{
		n: 1193,
		date: "2026-12-07",
		text: "Turn On College in League Settings now works in the middle of the regular season. College starts right away and its season so far is simmed from opening night up to today, as if it had been on all along: every game, the weekly Top 25, bracketology, recruiting, injuries, and news dated to the night it happened. Then you pick a school to follow or coach. In the playoffs or the offseason it still starts next preseason.",
	},
	{
		n: 1192,
		date: "2026-12-07",
		text: "3D games on phones: the courtside fans' pictures from before the crowd's faces come in are now cleared off the graphics card once the new ones are up, about 28 MB less memory in every game. That memory was never drawn again, and an iPhone page that holds too much memory slows its frames down.",
	},
	{
		n: 1191,
		date: "2026-12-07",
		text: "Roster injury badges: yellow now only means a player will play through his injury in the next game under your Play Through Injuries setting. A player who will be healed by the next game stays red until then.",
	},
	{
		n: 1190,
		date: "2026-12-07",
		text: "Team Info loaded from a link in Global Settings now stays up to date with that link, so new leagues get everything the file has today (like the real college uniforms and TV score bugs), not the copy from the day you pressed Load. For a league you already made, press Apply Team Info in League Settings.",
	},
	{
		n: 1189,
		date: "2026-12-07",
		text: "3D games: help defenders stop sagging onto the man with the ball. They stay between their own man and the ball the way NBA help does in real tracking, and only collapse when he drives or goes up in close. With the ball 8-15 ft from the rim, a second defender on him went from 48% of the time to 33% (NBA 26%), so you see far fewer phantom double teams that leave a man wide open.",
	},
	{
		n: 1188,
		date: "2026-12-07",
		text: "College in a real players league: real draft prospects now play at their real colleges (Cameron Boozer at Duke, AJ Dybantsa at BYU), placed before the rest of the rosters are made so every roster is still its usual size. The real draft classes stay real: each real prospect plays college ball until his real draft year, then the whole class goes to that draft. A league that already has its schools gets them when its first college season starts. Loading a league file with college no longer turns every school's players into free agents.",
	},
	{
		n: 1187,
		date: "2026-12-07",
		text: 'Pro teams too: the team dropdown in page titles spells the team out whenever there\'s room ("Atlanta Hawks", "All Teams"), and only shows the abbreviation when the full name won\'t fit. The list itself always shows full names.',
	},
	{
		n: 1186,
		date: "2026-12-07",
		text: "College game recaps link schools, never pro teams: in \"Up next: Visit the Indiana Hoosiers\", Indiana opens the Hoosiers' college roster instead of the Indiana Pacers. The same goes for the night's recap on the college Daily Schedule, game notes on college tournament pages and a school's season note.",
	},
	{
		n: 1185,
		date: "2026-12-07",
		text: "3D games: the two big men no longer meet at center court for a handshake and a close-up before the opening tip. They walk straight to the circle and the ball goes up, about 3 seconds sooner.",
	},
	{
		n: 1184,
		date: "2026-12-07",
		text: "College: the Projected Bracket is now part of the national Tournament page instead of its own page. Until the field is picked, the Tournament page shows the latest projection (pick an older one beside the season), with Seed List, Bubble and Conferences tabs and the Full Bracket. Once the field is set, it's the real bracket.",
	},
	{
		n: 1183,
		date: "2026-12-07",
		text: "Old replays now show the real look of their own season: the jerseys, court, team score bug and banners Team Info has for that team that season, and each player's real shoes and gear from then, even if the game was saved before Team Info was in the league. College replays get their school's School Info uniforms and floor. A jersey, court or score bug someone uploaded for the team stays on its replays. Press Apply Team Info in League Settings once to bring it in.",
	},
	{
		n: 1182,
		date: "2026-12-07",
		text: 'College: the school dropdown in page titles spells the school out whenever there\'s room ("#3 Kentucky Wildcats"), and shows just "#3 Kentucky" when the full name won\'t fit, instead of the abbreviation. The list itself always shows full names.',
	},
	{
		n: 1181,
		date: "2026-12-07",
		text: "3D game intro: the awkward camera shots are fixed. The shot of a player's shoes and the tight shot of only the crowd are gone, the close-ups of each team's key player now show him from the waist up instead of just his head, the low shot on the floor finds a spot where nobody walks in front of the camera, and there's a new shot from up in a corner of a team shooting at its basket.",
	},
	{
		n: 1180,
		date: "2026-12-07",
		text: "Live game: the 3D speed now has 1.25x and 1.75x too, so it's 1x, 1.25x, 1.5x, 1.75x or 2x.",
	},
	{
		n: 1179,
		date: "2026-12-07",
		text: "When College starts in a league (Turn On College, or a new league with College), the draft prospects already made go to the schools their College lines name: a prospect listed at Kentucky starts out on Kentucky's roster. They're placed before the rest of the rosters are made, so every roster is still its usual size.",
	},
	{
		n: 1178,
		date: "2026-12-07",
		text: "College Power Rankings and the efficiency ratings are now one page. On the College side, Power Rankings (KenPom with the real School Info file) leads with AdjEM, AdjO, AdjD, tempo, luck and strength of schedule, ranked by AdjEM, and keeps the team rating, last 10, margin, age and rating ranks to the right. Pro Power Rankings is unchanged.",
	},
	{
		n: 1177,
		date: "2026-12-07",
		text: "College scores bar with Real Calendar on: the days before your school's opener now show as off days, starting from the pros' opening night, since those are real days the NBA is playing. Before, the bar jumped straight to the opener.",
	},
	{
		n: 1176,
		date: "2026-12-07",
		text: 'League History and Season Summary: the league\'s logo is now part of the page title instead of floating off to the right of the links. With the NBA or NCAA logo, League History reads as the logo then "History", on both the pro and college sides.',
	},
	{
		n: 1175,
		date: "2026-12-07",
		text: "3D games: teammates stop crowding the man with the ball. When he gets inside the arc, the other four give him room the way NBA teammates do in real tracking instead of standing a few feet behind him on his side of the floor. With the ball 8-15 ft from the rim, a teammate hanging within 8 ft of him is down from about 30% of the time to under 20%, close to the NBA's 12%, so drives and post-ups draw fewer extra defenders.",
	},
	{
		n: 1174,
		date: "2026-12-07",
		text: "College games can auto-save replays too: League Settings > Auto-Save Replays now has a College box beside the Pro one. Pick conference tournaments, the National Tournament, the Invitational, events, feats & game winners, or any schools one by one (there's a box to find a school). Their games save a rewatchable replay just like picked pro teams' games do.",
	},
	{
		n: 1173,
		date: "2026-12-07",
		text: "A draft prospect's college now opens that school's college roster, switched to the College side, instead of the list of everyone who ever played there. The same goes for the college of any player who came through your college level on Player Bios and Relatives.",
	},
	{
		n: 1172,
		date: "2026-12-07",
		text: "The basketball at the start of a game's lead-in is much lighter on your phone: the big ball, its reflection and the set behind it are no longer drawn where nothing of them shows, and its pebbles take a fraction of the work. It looks exactly the same, and the 3D game getting ready under it isn't slowed down as much.",
	},
	{
		n: 1171,
		date: "2026-12-07",
		text: "College: every recruit now comes out of a high school, shown on his player page and in a High School column on the Recruiting page. Home states follow where real D1 players come from, and the best recruits go to national prep schools and powerhouse programs far more often. With the real Team Info file they're real schools, every US high school (load the file again in Global Settings, then press Apply Team Info in League Settings); without it they're made-up ones.",
	},
	{
		n: 1170,
		date: "2026-12-07",
		text: 'The 3D game\'s opening title now uses your league\'s name: a league named NBA opens with "NBA Basketball" instead of "Pro Basketball". Leagues with no name still say "Pro Basketball", and college games still say "College Basketball".',
	},
	{
		n: 1169,
		date: "2026-12-07",
		text: "College: the NCAA Tournament now has its real March Madness score bug in the real School Info file (2025 on): one bar on CBS, TBS, TNT and truTV with the network's mark at the left, the seed on its own darker tile, and the round on two lines when it's long (\"NCAA East / 2nd Round\"). Load the real Team Info file again in Global Settings, then press Apply Team Info in League Settings, to get it.",
	},
	{
		n: 1168,
		date: "2026-12-07",
		text: "College now has its own difficulty: League Settings > General > College Difficulty (Easy, Normal, Hard, Insane or a custom number, like BBGM's Difficulty). Harder makes a coach's recruiting work count for less with recruits and transfers (Hard 80%, Insane half) and makes his players likelier to leave after the season; Easy does the opposite. Normal plays as before.",
	},
	{
		n: 1167,
		date: "2026-12-07",
		text: "College promises are gone. Recruits and transfers no longer take promises of a starting job or minutes, so promising every kid a start stopped being the best play. NIL offers, official visits and how hard you recruit him are what win him over. Promises already made don't count any more.",
	},
	{
		n: 1166,
		date: "2026-12-07",
		text: "College recruiting is easier to work: a Shot column gives your odds of landing each kid by the time he decides if you go after him, a Notes column says what's next with him (needs an offer, decides week 13, visit, promise), Suggested targets lists the best kids you have a real shot at and can afford, and filters for position, stars, home (your state or region) and shot narrow the class and the suggestions. The transfer portal gets the same.",
	},
	{
		n: 1165,
		date: "2026-12-07",
		text: "A college recruit's player page now has everything about his recruitment in a Recruiting section: his mood about your school, where you stand, what he wants, when he's ready to commit, every school after him with its odds and who's had him on a visit, and all your moves right there (Recruit, priority, offers with your odds at each, promise, official visit, pull offer). The top of his page shows his class, stars and rank and his NIL ask instead of a made-up contract and draft year. Portal players get the same.",
	},
	{
		n: 1164,
		date: "2026-12-07",
		text: "College recruiting: the top of the Recruiting page counts your commits against your open scholarships and shows your class's national rank, which links to a Class Rankings page (also under \"More\" beside Recruiting and Stay or Leave): every school's class this year and last year by stars.",
	},
	{
		n: 1163,
		date: "2026-12-07",
		text: "League mates who aren't simming see the same Auto Play Scheduler as the person who is: the room's rules (read only), the countdown and the list of sims to come. When the room's auto play is off, it just says so.",
	},
	{
		n: 1162,
		date: "2026-12-07",
		text: "College recruiting: the class is named for its graduating year like real recruiting (a 2025-26 season's seniors are the Class of 2026), the class table starts with the best-ranked kids, your list with the ones you're closest to landing, and the weekly report keeps every week of the class behind \"Show all weeks\". Before the season the page says when the class arrives instead of showing an empty table.",
	},
	{
		n: 1161,
		date: "2026-12-07",
		text: 'College recruiting shows where you stand with every recruit: a Standing column ("2nd of 6, DUR leads", "1st of 5", "Committed"), and the Negotiate window lists every school after him with its odds, what he wants, when he\'s ready to commit, and warns you when you lead without an offer. On phones, Standing and your buttons sit right next to the name.',
	},
	{
		n: 1160,
		date: "2026-12-07",
		text: "The Auto Play Scheduler lists every sim to come under your rules: when it runs, which league day it plays and how many games. In a shared league the list ends at the next day everyone has to ready up for.",
	},
	{
		n: 1159,
		date: "2026-12-07",
		text: "The Auto Play Scheduler page is much simpler: Start/Stop with the next sim's countdown, then your rules. Each rule sims a day every so many minutes, on the days you pick, between two times, for the whole season or only before or after the trade deadline (say every 20 minutes before it and every 15 after). Add rule adds another. Set times, stop conditions and the sim log are gone.",
	},
	{
		n: 1158,
		date: "2026-12-07",
		text: "3D games: defenders no longer leave the man with the ball alone. The man guarding him stays on him, and the nearest help steps into his way to the rim, both the way NBA defenders do in real tracking. A wide-open drive lane for a second or more now happens about half as often, and kick-outs to the top aren't caught with the whole defense still in the paint.",
	},
	{
		n: 1157,
		date: "2026-12-07",
		text: "The college tournament pages' title is now a dropdown: pick the kind of tournament (national, Invitational, Conference Tournaments, Early Season) right in the title, then the conference or event beside it, then the season. The repeated name under the title is gone.",
	},
	{
		n: 1156,
		date: "2026-12-07",
		text: "College nights now have a Nightly Recap video on the college Daily Schedule (the Recap tab on phones): your school's game and every game with a Top 25 team, national tournament games too, biggest first, up to 12 a night. The plays are on the college floor under the college score bug, in halves with the 30-second shot clock, and the cards show each school's Top 25 rank (a tournament game's seed). Nights played before this update have no video.",
	},
	{
		n: 1155,
		date: "2026-12-07",
		text: 'A school\'s "made Invitational" or "won Invitational" (on its roster, history, season preview and the school picker) now opens the Invitational\'s own bracket instead of the national tournament\'s.',
	},
	{
		n: 1154,
		date: "2026-12-07",
		text: "iPhone fix: starting a second 3D game (or a game after a team's day on the roster) without reloading the page could crash the page. Safari held on to everything the last 3D scene had put on the graphics card long after you left it, so the next game started with two scenes' worth. Now it's all let go of the moment you leave a 3D scene.",
	},
	{
		n: 1153,
		date: "2026-12-07",
		text: "College links stay on the college side. A school's record on its roster now opens the college standings (it opened the NBA's), and the years on a college player's page open his college game log. The same goes for Export Players' links, a college game's \"All games this day\", standings and bracket, and the school calendar.",
	},
	{
		n: 1152,
		date: "2026-12-07",
		text: "College tournaments each have their own page now. The conference tournaments have their own Conf Tournaments page in the League menu, one conference's bracket at a time, so you can look them up during the national tournament too. The Invitational and the early-season events are their own pages as well, picked from the dropdown at the top. Tapping a tournament game's line (\"SEC Tournament · First Round\") on its box score, recap or Daily Schedule card now opens that tournament's own bracket, not the national one.",
	},
	{
		n: 1151,
		date: "2026-12-07",
		text: 'College tournament on a phone: the Full Bracket\'s swipes now follow its map. Swipe up or down between the two regions on the same side (East and Midwest, West and South), and sideways to the middle and across to the other side. Also, on the Opening Round and region tabs a long school name like "North Carolina Central" stays on one line (cut short on a narrow box, with the full name when you hover or long-press), so it no longer runs into the record and the row below. On a phone the Opening Round boxes now use the full width, so most names fit whole.',
	},
	{
		n: 1150,
		date: "2026-12-07",
		text: 'College game recaps now read like college games: halves instead of quarters, Top 25 ranks before ranked schools ("the No. 12 Blue Herons"), records with the conference record ("15-3, 3-1 CPC"), ranked upsets, where a school sits in its conference, and in tournament games the round, region and seeds, who moves on, who\'s out and who wins it all (with the real tournament names when the league uses the Team Info file). The college Daily Schedule now has a recap of the day, a Top 25 roundup (the Recap tab on phones), a line under each of the night\'s biggest games, and Headlines.',
	},
	{
		n: 1149,
		date: "2026-12-07",
		text: "College tournament games are now played at neutral sites with real crowds. The national tournament goes to real host cities (the opening round in Dayton, the first weekend in pro arenas near the top seeds, then the regions, and the Final Four in a football dome with 70,000), conference tournaments go to a city near their schools, and November events have their own places. Attendance goes by the round and how big and how near the two schools are. In 3D the building, floor and boards belong to the event and its city, not either school: plain wood floor, no school banners, no color-out. Each school's fans sit at their own end and behind their bench, with neutral fans in between, and the box score says where the game was played. The Final Four's dome isn't built in 3D yet, so for now it plays in a big arena.",
	},
	{
		n: 1148,
		date: "2026-12-07",
		text: "College Daily Schedule now knows what day it is. Before the college opener (or any night the pros play without college games), the next college night's games no longer show Watch and Sim, and that day isn't marked as today: it shows Sim to day instead, like a future day on the NBA side. Watch and Sim come back on the college games of the actual day. The college Play menu also only offers One day (live) when there are college games that day.",
	},
	{
		n: 1147,
		date: "2026-12-07",
		text: "College national tournament days now follow the real schedule. The first and second rounds are played in pods, so every region plays both Thursday and Friday (and Saturday and Sunday) instead of two whole regions a day, and the opening round is split over Tuesday and Wednesday (a Wednesday winner always plays Friday). The regional rounds stay two regions Thursday and Saturday, two Friday and Sunday. Starts with the next tournament drawn; one already under way keeps its days.",
	},
	{
		n: 1146,
		date: "2026-12-07",
		text: 'College tournament games now say which tournament, region and round they are ("NCAA Tournament · East · First Round", "NIT · First Round", "SEC Tournament · Quarterfinals", with the real names when the league uses the Team Info file) on the Daily Schedule cards, the box score, a school\'s schedule and the live game header (no more "Game 1"). In tournament games each school\'s seed shows before its name in place of its Top 25 rank, everywhere the game is shown, and the live game header names the schools instead of their nicknames.',
	},
	{
		n: 1145,
		date: "2026-12-07",
		text: "Pro/College switch fixed: tapping NBA on the college Daily Schedule now opens the NBA's Daily Schedule on today's games with the switch on NBA (it stayed on NCAA and showed a mix of both with no team names). Every page now switches cleanly both ways. The date and season at the top follow the side you're on: on the college side they show where the college season is (Preseason, Regular season, Conference tournaments, the national tournament, Offseason, Stay or Leave, Transfer portal) and open the college page for it, and the date opens the college Daily Schedule.",
	},
	{
		n: 1144,
		date: "2026-12-07",
		text: "College tournament page: a new Full Bracket tab shows the whole national tournament the way it's printed, two regions down each side flowing in to the semifinals and final in the middle, with winners moving on as soon as their game ends. On a phone it shows one region at a time: swipe to go across the bracket (the left side's two regions, the middle, then the right side's two), with a small map of the bracket at the top showing where you are (tap it to jump).",
	},
	{
		n: 1143,
		date: "2026-12-07",
		text: "College live games: the header above the game no longer shows the TV network's logo (the score bug and the lead-in already carry it), and it now shows the spread next to the over/under, the same line the schedule and scores bar quoted (like \"MUR -12.5 · O/U 141\"). The over/under was also wrong for college games, a pro-sized number like 219.5; it's now the college line. Finished college box scores show the same line.",
	},
	{
		n: 1142,
		date: "2026-12-07",
		text: 'The scores bar no longer cuts off a ranked school\'s name when its betting line or score is long (like "11 MUR -5.5"). That day gets a little wider instead.',
	},
	{
		n: 1141,
		date: "2026-12-07",
		text: "College pages named by the real-names file now use the logo as the page title: the kenpom.com logo stands in for the word KenPom (no second logo under it), and AP Top 25 shows the AP logo, then Top 25. Bracketology no longer shows the ESPN logo. A school's roster page now lists its KenPom ranks (overall, offense, defense), linked to the full ratings.",
	},
	{
		n: 1140,
		date: "2026-12-07",
		text: "College pages' school dropdown shows each ranked school's Top 25 rank before its name, like \"#3 UK\" (the full name on a computer). It follows each new poll, and pages for a past season show none.",
	},
	{
		n: 1139,
		date: "2026-12-07",
		text: "Coaching a school with no pro team, the Play button is green again (red is for leagues where you only watch), and the Leagues list shows your school instead of a pro team. Running a pro team and coaching a school, the Leagues list shows both.",
	},
	{
		n: 1138,
		date: "2026-12-07",
		text: "College players start with NIL deals: when college is turned on (or a new college league starts), every school's roster is paid like a league that's been running, so NIL payrolls are no longer $0 the first season. A league already showing $0 gets its deals when the regular season starts. Also fixed for college that's just been turned on: League History no longer errors before the first season, Coach History shows your school right away with college wording, and graphs, Advanced Search and Yearly/Progressive Leaders no longer list seasons from before the schools arrived.",
	},
	{
		n: 1137,
		date: "2026-12-07",
		text: "The Skip button on the TV lead-in before a game is now in the bottom right corner, with the lead-in's bars moved up a little to clear it.",
	},
	{
		n: 1136,
		date: "2026-12-07",
		text: "College can now be turned on in a league you already have: League Settings, Turn On College. In a preseason the schools arrive right away and you pick a school to coach or follow; any other time college starts at the next preseason. Once it's on, it stays on.",
	},
	{
		n: 1135,
		date: "2026-12-07",
		text: "Team logos are back in the 3D pictures. The Celtics, Hornets, Nuggets, Pistons, Rockets, Pacers, Bucks, Timberwolves, 76ers, Raptors, Wizards and many old teams had no logo in 3D (an empty dark circle on the locker room carpet, a blank locker room TV, plain warm-up tops and banners), and on iPhones any team's logo could go missing. They all show now.",
	},
	{
		n: 1134,
		date: "2026-12-07",
		text: "The day recap loads much faster. Each highlight now plays out from its own possession instead of the whole game being set up first, and the next game's court gets ready while the FINAL card is up, so every GAME RECAP card is just its few seconds and the plays start right after.",
	},
	{
		n: 1133,
		date: "2026-12-07",
		text: "Releasing a player from your roster asks you to confirm first again, with what you'll still owe him. Releasing several at once asks too, and the Undo button still shows after a release.",
	},
	{
		n: 1132,
		date: "2026-12-07",
		text: "3D games: a shooter's name now stays under him after he lets the ball go, until it hits the rim or goes in (a blocked shot, until the block). A dunker's name stays under him until somebody else has the ball, usually the other team taking it out. Catch-and-shoots and alley-oops no longer flash the name for a split second.",
	},
	{
		n: 1131,
		date: "2026-12-07",
		text: "College 3D games: after the final horn both teams now line up along the sideline in front of the scorer's table and walk past each other shaking hands, players first and the coaches at the back of each line. Each college bench also has three assistant coaches now, sitting at the end by the table, and they join the line behind the head coach. Pro games keep their dap-ups.",
	},
	{
		n: 1130,
		date: "2026-12-07",
		text: "The TV lead-in before a game you watch has new camera shots, more like a real national broadcast: a low shot moving along the floor past the stands, the crowd from courtside, close-ups of each team's key player with the crowd soft and out of focus behind him, a close-up of a player's shoes as he dribbles, and a high look over the starters. Before the opening tip, the two players jumping it now shake hands at center court, and the picture goes up high over the circle for the toss.",
	},
	{
		n: 1129,
		date: "2026-12-07",
		text: "College: the Sportsbook is on the College side too, built like the pros' book. Every college game has a spread, moneyline, total and props off the Efficiency Ratings, and futures cover the national title, the Final Four, each conference's tournament and regular season, regular season win totals and the national awards. Each school has its own $1M wallet a season; you bet from the school you coach (following a school, you can see the lines but not bet).",
	},
	{
		n: 1128,
		date: "2026-12-06",
		text: 'With the real Team Info file, the league goes by its real name: the League menu is NBA on the Pro side and NCAA on the College side, and so are League Leaders, League Stats, League Finances, League History, the dashboard\'s leaders and headlines, the Standings "League" view and "league champs". To put it on, load the Team Info link again in Global Settings, then press Apply Team Info in League Settings. League Settings also has League Name and College League Name to set or clear them by hand.',
	},
	{
		n: 1127,
		date: "2026-12-06",
		text: "College schedules closer to real life. A school's Schedule and calendar now show every game, its early-season event's later rounds too (opponent TBD until the round before is over), and the calendar opens on November before the season starts. December plays like real D1: games through the exams with Saturday the big night, a quiet night just before Christmas and only one or two games over the holidays. And the big programs meet every year on a neutral floor in two showcases (the real Team Info file names them the Champions Classic and the CBS Sports Classic). New seasons' schedules.",
	},
	{
		n: 1126,
		date: "2026-12-06",
		text: "College: the green and red behind ratings (player page, ratings popup) now compare a college player with other college players, not with the pros. A top college player looks as green as a top pro, an average one stays plain. Pro ratings look the same as before.",
	},
	{
		n: 1125,
		date: "2026-12-06",
		text: "3D games on phones: smoother once the lead-in is over. Its close-ups kept every player's jersey lettering and finest hair loaded on your phone's graphics card well into the game, right while the rest of the game was still loading, and that pushed some phones into stutters (around 40 fps for the first half). They're let go of the moment the game comes on and reload only when a player is in close again.",
	},
	{
		n: 1124,
		date: "2026-12-06",
		text: "College: the scores bar on the College side shows your school's games again, with both schools' names, logos and Top 25 ranks, final scores, and the line on the next game, just like the Pro side's.",
	},
	{
		n: 1123,
		date: "2026-12-06",
		text: "College with the real Team Info file: pages, the poll and the national awards go by their real names and logos. Efficiency Ratings is KenPom, Projected Bracket is Bracketology, the Top 25 is the AP Top 25, Class Rankings are 247Sports Team Rankings, and the awards are the Naismith Player of the Year, Naismith Defensive Player of the Year, Wayman Tisdale Award, AP All-America and National Collegiate Basketball Hall of Fame (old seasons too). Press Apply Team Info in League Settings to put them on.",
	},
	{
		n: 1122,
		date: "2026-12-06",
		text: "New League: with College switched on, Pick your team has a None option, so you can coach (or just follow) college while every pro team is run by the computer, like the New College League page.",
	},
	{
		n: 1121,
		date: "2026-12-06",
		text: "New leagues now start with Real Calendar on (games on real dates, one night per sim day), college included. You can still turn it off in the new league's settings or later in League Settings. Leagues you already have, and league files that saved the setting, stay as they are.",
	},
	{
		n: 1120,
		date: "2026-12-06",
		text: "College: new Efficiency Ratings page (college side menu), the tempo-free ratings college fans follow. Every school's adjusted offense and defense (points per 100 possessions against an average team on a neutral floor), the margin between them, adjusted tempo, luck, and strength of schedule, each with its rank, worked out from the games like the real ones: opponents and home floor accounted for, recent games counting more, blowouts trimmed, and a preseason rating that fades out by late January. Past seasons are kept. College games to come now show the predicted line, total and the favorite's chance to win, and the Projected Bracket seed list has each team's ratings rank.",
	},
	{
		n: 1119,
		date: "2026-12-06",
		text: 'Shared leagues: once every team has readied up for a stop like Dec 15, Play works right away. Coming back to the app, it could be turned away for about a minute ("the league sims on once every team has readied up") because your device hadn\'t heard the ready-ups yet. Now it checks first.',
	},
	{
		n: 1118,
		date: "2026-12-06",
		text: "College: every underclassman now has a real chance of leaving for the draft, set the way today's NIL-era players decide: where he'd go on a draft board (projected top picks go 99%+, late firsts often, second-rounders mostly come back), his class, mood traits, a Top 25 team, injuries and NIL. After the national title game some declare (a few just testing the waters) and the rest withdraw at the deadline. See the odds on a player's page, in Draft Scouting's Draft column, and on Stay or Leave, where paying a declared player more NIL can talk him into coming back.",
	},
	{
		n: 1117,
		date: "2026-12-06",
		text: "Tables line up better, from Basketball GM's latest update: numbers are right-aligned so their digits line up, tables are only as wide as what's in them, and box scores and standings got the same treatment. Pro and college pages both.",
	},
	{
		n: 1116,
		date: "2026-12-06",
		text: "3D faces: noses look like normal noses. The bump partway down the bridge is gone: the face under every nose was bulging out under its top, and a few noses had a hump or a hook of their own. Bridges now run straight (or dip a little) from between the eyes down to the tip, and noses still come long, short, wide, narrow, pointed, round and turned up.",
	},
	{
		n: 1115,
		date: "2026-12-06",
		text: "College: the real School Info file now names every tournament and event: each conference's tournament (SEC Tournament, Big East Tournament...), the NCAA Tournament's rounds and regions (Opening Round, Sweet 16, Final Four...), the NIT's rounds, the early-season events (Maui Invitational, Battle 4 Atlantis, Players Era...) on their real weeks, and the conference challenges. Apply Team Info renames this season's too. The TV strip on a college game names the event and round again.",
	},
	{
		n: 1114,
		date: "2026-12-06",
		text: "3D games: blocks look and play more like real ones. A blocked layup now drops softly off the hand near the rim instead of being fired out, and a blocked jumper flies on up and out the way real swats do. The blocker's arm swings on through the ball and both arms come down to his sides as he lands, instead of staying stuck out in front, and the blocker and the shooter go after the loose ball right away. Chase-down blockers also come up a little wider beside the shooter instead of brushing through him.",
	},
	{
		n: 1113,
		date: "2026-12-06",
		text: "The TV lead-in now opens every game you watch, pro and college, in place of the old matchup board. The open is the real 3D game ball, then each team's ball with its logo; a close-up of each team's leading scorer shows his season averages; and the starters bars show the players' own 3D heads instead of drawn faces.",
	},
	{
		n: 1112,
		date: "2026-12-06",
		text: "From BBGM: tables space their columns out more on bigger screens and squeeze to fit on phones, sort arrows only show on the column you sorted by (or when you point at one), long table titles wrap instead of getting cut off, and the All-Star draft picks the right captain when a player has been deleted.",
	},
	{
		n: 1111,
		date: "2026-12-06",
		text: "College: college awards now show in the Awards column of a player's stats tables (POY, AA1, ALC and so on, like a pro's). Team Graphs draws schools as dots with your school's logo, so 365 schools no longer pile up in one blob. Career Totals and Advanced Search on the college side drop the pro-only columns (contract years, draft, pro experience), and Postseason replaces Playoffs. Opening the transfer portal now warns about your own unpaid returning players instead of pro free agency.",
	},
	{
		n: 1110,
		date: "2026-12-06",
		text: "The Save/Cancel bar at the bottom of League Settings (and other settings forms) now sits just above the scores bar instead of hiding under it, open or collapsed.",
	},
	{
		n: 1109,
		date: "2026-12-06",
		text: "College: if you don't coach a school, you now follow one, like spectator mode follows a team. The first time you open the College side it asks which school (Tools > Switch School changes it, or lets you coach it). Its games fill the scores bar, its news pops up, it's highlighted on every list, and the college dashboard is its page. In shared and online leagues each device follows its own school.",
	},
	{
		n: 1108,
		date: "2026-12-06",
		text: 'College: every school now plays in its real home town (Durham, Chestnut Hill, Pullman...), saved with its map spot, so game recaps open with the right dateline ("DURHAM, N.C. —") and travel in the schedule goes by real distances.',
	},
	{
		n: 1107,
		date: "2026-12-06",
		text: "College: your school's news now pops up like your pro team's: recruits signing, transfers in and out, players leaving for the draft, awards, big games, injuries and recoveries, and moves in the Top 25. It only pops up on the college side, and your pro team's news only on the pro side.",
	},
	{
		n: 1106,
		date: "2026-12-06",
		text: "College: a player's page now follows the Pro/College switch. On the college side it's his college career (every stats table, his ratings by school, NIL, college awards, feats and moves); on the pro side it's his pro career, and an \"Include college\" checkbox on his tables adds his college seasons (remembered on your device). Players on the Draft and Draft Scouting pages open on the college side.",
	},
	{
		n: 1105,
		date: "2026-12-06",
		text: "College: a new Projected Bracket page in the League menu, put out like the real bracket projections: once before the season, every Tuesday through January, Tuesdays and Fridays in February, and every day of March through Selection Sunday. It shows the projected field bracket by region, the seed list with each team's record, power rank and quadrant records, the bubble (last four byes, last four in, first and next four out), bids by conference, and who moved since the last one. Once the real field is out, the final projection says how close it came.",
	},
	{
		n: 1104,
		date: "2026-12-06",
		text: "With a Team Info file loaded in Global Settings, a new random players league (and the New College League page's pro side) now starts with today's real NBA teams in their real names, logos, jerseys, courts and score bugs, plus the file's trophy and national networks, like a real players league. Customize Teams can still swap them for made-up teams.",
	},
	{
		n: 1103,
		date: "2026-12-06",
		text: "Coarse Ratings can now cover pro players only, college players only, or both: League Settings > Challenge Modes > Coarse Ratings For (in leagues with college). A pro's college seasons follow the college choice.",
	},
	{
		n: 1102,
		date: "2026-12-06",
		text: 'The Pro/College switch is now a two-way switch with the side you\'re on raised. A league can have its own logos: League Settings has League Logo and College League Logo (a picture link), a league file can carry them, and Team Info can list them as "leagueLogos": {"pro": link, "college": link}. A logo takes the place of its word on the switch and shows on League History and Season Summary.',
	},
	{
		n: 1101,
		date: "2026-12-06",
		text: "College: a watched college game now opens like a TV broadcast while it loads: an open with both schools' logos and ranks, a look over the building with the matchup bar, the crowd, a player warming up in close, then each school's starters across the bottom before the tip.",
	},
	{
		n: 1100,
		date: "2026-12-06",
		text: "College: in the offseason the college side's Play menu says Until Stay or Leave and Open the transfer portal instead of the pro re-signing and free agency steps.",
	},
	{
		n: 1099,
		date: "2026-12-06",
		text: "College: on the college side the Play menu has the college season's stops instead of the trade deadline, All-Star and playoffs: Until conference tournaments, Until the national tournament, and Through it. One day (live) opens the college Daily Schedule.",
	},
	{
		n: 1098,
		date: "2026-12-06",
		text: "College: during the season the Tournament page shows the national tournament field as it would be if the season ended now (conference leaders get the automatic bids), region by region, like the pro Playoffs page.",
	},
	{
		n: 1097,
		date: "2026-12-06",
		text: "College: a watched college game's score bug now says what kind of game it is (conference play, an event, a tournament round) and shows a Top 25 school's rank before its name. With the Team Info file applied, college games carry real TV network bugs, starting with ESPN.",
	},
	{
		n: 1096,
		date: "2026-12-06",
		text: "College: every early-season event gets its own name (some names were used twice in a season). Starts with next season's events.",
	},
	{
		n: 1095,
		date: "2026-12-06",
		text: "College: a player's country flag on the college side (roster, player page, Player Bios) now opens that country's college players instead of jumping to the pro list.",
	},
	{
		n: 1094,
		date: "2026-12-06",
		text: "College: the Daily Schedule's standings start on the Top 25, with a dropdown for any conference. The next college night's games can be watched or simmed even when it's a day or more ahead (the days before it are played first). The Pro/College switch has a new look, and on the college side, page menus no longer offer pro choices and the $ Sportsbook link is gone.",
	},
	{
		n: 1093,
		date: "2026-12-06",
		text: "College: the Pro/College switch at the top now keeps you on your side. Notes, settings, tools and search stay on whichever side you picked, the scores bar and ticker only show that level's games, and the pro side no longer has a College menu. Each league remembers its side on this device.",
	},
	{
		n: 1092,
		date: "2026-12-06",
		text: 'College: a ranked school\'s Top 25 rank now shows before its name almost everywhere, like "5 Durham" on TV: box scores, schedules, the scores bar, game logs, player pages, news and the 3D game\'s score bug and intro. Games show the rank each school had going in. Records also show the conference record once a school\'s conference games start, like "18-4, 9-2 Conf".',
	},
	{
		n: 1091,
		date: "2026-12-06",
		text: 'College is now on the New League page: "New league » College" on the Leagues page makes a league where you coach a school (a pro team too, if you want one). Every other new league has a College switch under your team, which adds the college level, with a school of your own to coach or none.',
	},
	{
		n: 1090,
		date: "2026-12-06",
		text: "College: a school's Schedule page now has the month calendar, like a pro team's in a Real Calendar league. Its games show on their dates with results in green or red, and tapping any other night opens that night's college games.",
	},
	{
		n: 1089,
		date: "2026-12-06",
		text: "3D games now show 3D heads on every device: each player's head is built around his own face drawing, with a real 3D nose. The flat drawn faces are gone, and so is the 3D Heads choice in Global Settings.",
	},
	{
		n: 1088,
		date: "2026-12-06",
		text: "College: schools no longer sit for one or two weeks without a game in November and December. Every school now plays every three or four nights from opening night, about 7 or 8 games in its first four weeks, as real Division I teams do. Longer breaks come only around exams and Christmas. Schedules made from now on, at the start of each college season, get this.",
	},
	{
		n: 1087,
		date: "2026-12-06",
		text: "College: the Top 25 is now a media poll voted like the real one. About 60 made-up writers and broadcasters each rank 25 schools every week (25 points for first down to 1 for 25th), and the page shows points, first-place votes, others receiving votes and who dropped out. Tap a school's points or Ballots to see every voter's ballot. Polls come out every Monday, the last one after Selection Sunday and the final one after the title game. College standings also show every school at 0-0 in the preseason now.",
	},
	{
		n: 1086,
		date: "2026-12-06",
		text: "College 3D games: a third arena for schools with 8,500 to 10,500 seats, an old gym built from a real one. Bench bleachers are pulled out onto the floor along both sides, with a press row in front of one of them, and rows of chairs and low platforms behind the baskets. An oak wall rises from the floor to a steep balcony that runs all the way round, and steel arches hold up a wood ceiling.",
	},
	{
		n: 1085,
		date: "2026-12-06",
		text: "Shared leagues: each sim day uploads about a third less, so league mates catch up faster. A player now goes up as what the day changed instead of his whole career. Everyone in a shared league needs this version: an older app stops and asks to update instead of reading the league wrong.",
	},
	{
		n: 1084,
		date: "2026-12-06",
		text: "College: on the College side the whole menu is college now. Free Agents is Recruiting (the Transfer Portal in its weeks), Stay or Leave sits under it, Playoffs is Tournament, Top 25 is under League, and trades, the draft and other pro-only pages are gone from it. The Recruiting and Stay or Leave pages show the College side.",
	},
	{
		n: 1083,
		date: "2026-12-06",
		text: "College 3D games: a second arena for schools with 12,500 to 15,000 seats, built from a real one. It is round, under a concrete dome with striped ribs, with a round light ceiling hung from the middle and the board's long screens along the sides. The lower bowl and the 200s rise from the floor to a walkway, and the 300s go all the way around above it. The school it was built from gets its own copy in purple with the real college School Info file (apply it again).",
	},
	{
		n: 1082,
		date: "2026-12-06",
		text: "College 3D games: schools with 12,500 to 15,000 seats now play in an arena built from a real one. It is round, under a ribbed dome with a ring of lights and two light trusses, with bench seats in the lower bowl, chairs on one side and on the floor, a ramp through one end, and an upper deck all the way around over a walkway. The school it was built from gets its own copy in black and gold with the real college School Info file (apply it again).",
	},
	{
		n: 1081,
		date: "2026-12-06",
		text: "College: the built-in conferences and the nicknames that belong to one real school now have made-up names (the Atlantic Coast is the Coastal Piedmont, Chapel Hill Tar Heels are the Chapel Hill Longleafs). The real college School Info file brings every real name back. Leagues you already have keep their names.",
	},
	{
		n: 1080,
		date: "2026-12-06",
		text: "College 3D games: a second arena for schools with 8,500 to 10,500 seats, built from a real one. It has a low dark wall around the floor, pulled-out first rows, a white wall with an open concourse and TVs behind the lower bowl, an upper deck all the way around, and a white fabric roof on cables with one board hanging over center court. Schools that size now split between the two arenas. The school it was built from gets its own copy in red with the real college School Info file (apply it again).",
	},
	{
		n: 1079,
		date: "2026-12-06",
		text: "College 3D games: a second arena for schools with 10,500 to 12,500 seats, built from a real one. Its corners are cut off at an angle, the first rows are pulled-out stands on the floor with a walkway behind them, there are boxes at one end and a wall of framed pictures at the other, and one board hangs over center court. Schools that size now split between the two arenas. The school it was built from gets its own copy in crimson with the real college School Info file (apply it again).",
	},
	{
		n: 1078,
		date: "2026-12-06",
		text: "College 3D games: a new arena for schools with 10,500 to 12,500 seats, built from a real one. It is one bowl with black seats at center court, bench bleachers at one end, suites along the sides under a ribbon board, and four video boards hanging in the corners instead of one over center court. A school's own colored arena (like Wisconsin's red seats or Kentucky's blue ones) now comes with the real college School Info file: apply it again to get them. Without it, every school plays in the grey copies.",
	},
	{
		n: 1077,
		date: "2026-12-06",
		text: "College 3D games: schools with 15,000 to 18,000 seats now play in an arena built from a real one. It has a low dark wall around the floor, tunnels at the corners, railings down the aisles behind the baskets, white box fronts, a club level above them, and a steep upper deck. The school it was built from plays in its own copy in its colors. Every other school that size, and every school in the biggest arena except the one it was built from, gets a neutral copy with grey seats.",
	},
	{
		n: 1076,
		date: "2026-12-06",
		text: "3D games: real alley-oops in the half court. A cutter or roller going up for a dunk now gets the pass as a lob thrown up over the passer's head, caught up in the air at the top of his jump, about as often as NBA teams throw them (a little over two a game). Before, half-court alley-oops almost never happened, and the few there were came off a chest pass.",
	},
	{
		n: 1075,
		date: "2026-12-06",
		text: "3D games on phones: less memory in use as a game starts, when a phone was running out and could reload the page. The jersey pictures and the courtside fans' pictures are no longer kept twice, and the worker that prepares the game lets go of its memory right after it finishes instead of 20 seconds later. Nothing looks different.",
	},
	{
		n: 1074,
		date: "2026-12-06",
		text: "3D games: the ball handler no longer stands in the backcourt for a few seconds, throws it ahead, and then the catcher always throws an alley-oop. That was a fast break picked for a trip that took too long for one. Those trips are now brought up and played in the half court, and a steal or rebound back in the backcourt is dribbled up instead of held there.",
	},
	{
		n: 1073,
		date: "2026-12-06",
		text: "3D jerseys: every team's numbers and names are now in that season's real lettering, with its own font, outlines and drop shadow, instead of one plain font on every jersey. Front numbers also sit under the chest wordmark at their real size, where some used to run up into it.",
	},
	{
		n: 1072,
		date: "2026-12-06",
		text: 'Live games: the team bar above the 3D court is back, the way it was. Only the "Watching ...\'s live sim" line stays gone; Leave is still on the court with its other buttons.',
	},
	{
		n: 1071,
		date: "2026-12-06",
		text: "Team day: road practices in a local college's small gym are now on a college court, with the shorter college three-point line and the narrower 12-foot lane painted in the school's color. Practice in the team's own gym at home stays on the team's pro court.",
	},
	{
		n: 1070,
		date: "2026-12-06",
		text: "Daily Schedule: the game of the team you have picked on this device is now always at the top, then your league mates' games, then everyone else's. Before, all user teams' games were mixed together at the top in schedule order.",
	},
	{
		n: 1069,
		date: "2026-12-06",
		text: "Team day practice gym: the floor is now a college court, since it's a practice gym and not the arena. It has the shorter college three-point line, the narrower 12-foot lane painted in the team's color, and no arena floor picture. Road practices at a local college's gym use the same court.",
		quiet: true,
	},
	{
		n: 1068,
		date: "2026-12-05",
		text: "Tiered lottery: switching a league to it now gives teams their bonus balls for the dry years they already had. Each straight past season without a top 7 pick or a conference finals trip counts, going back through the league's history, and shows in the Bonus column on the Draft Lottery page. Before, everybody started at 0.",
	},
	{
		n: 1067,
		date: "2026-12-05",
		text: "3D games: after an offensive rebound, the play now goes on with the moves learned from NBA tracking as soon as the rebounder lands with the ball, instead of everyone standing still while he holds it for most of a second. And when a team that's ahead dribbles out the end of a game, that possession is played the learned way too, until the last few seconds when the defense stops guarding.",
	},
	{
		n: 1066,
		date: "2026-12-05",
		text: "Export Stats: in the individual games file, the second team's players now get the right W or L. Before, every player on the second team listed in a game had the result flipped.",
	},
	{
		n: 1065,
		date: "2026-12-05",
		text: "Team day training room: the cold tubs now hold water you can see, blue and rippling, and the player sitting in one has his shirt off, the water up to his chest. Before, the tubs looked like empty gray boxes and he sat in his T-shirt.",
	},
	{
		n: 1064,
		date: "2026-12-05",
		text: "3D court: a team's floor picture is now fetched once and kept, and tried again a few seconds later if it doesn't come through. Before, a recap or game could show a bare floor in the team's color with no court on it when the picture was slow to load.",
	},
	{
		n: 1063,
		date: "2026-12-05",
		text: "Team day: in the training room, the trainer now stands at the side of the player sat up on the table, by his knee, instead of kneeling right in front of him. The player stretching on the floor of the mat sits off to the side of his teammate, and the trainer at the boots cart stands a step back from the recliners.",
	},
	{
		n: 1062,
		date: "2026-12-05",
		text: "3D games: even more of every game is now played with the moves learned from NBA tracking. Fouls away from the ball, steals, passes thrown away and shots taken right after the ball is brought up were still acted out by the old scripted plays. Now they play out like every other possession, with the defender who grabs, steals or gets caught brought over in time. The old script went from about a tenth of half-court play to under 3%.",
	},
	{
		n: 1061,
		date: "2026-12-05",
		text: "3D games run smoother on phones in the middle of a game. The players' jersey numbers and names now use a small fraction of the graphics memory they did, about 40 to 60 MB less, and are only kept at full size while a player is close up. They look exactly the same.",
	},
	{
		n: 1060,
		date: "2026-12-05",
		text: "Score bugs: THE DIFF on the Cavaliers' bug now shows the Cavs' own lead on the road too, the way their TV does. It used to show the home team's, so Cleveland up 14-12 at OKC read -2.",
	},
	{
		n: 1059,
		date: "2026-12-05",
		text: "Nightly Recap: starting a recap over, or the page reloading it, no longer throws away the game it was getting ready. Before, the GAME RECAP card could sit for a minute or more on a phone while the game was set up again from scratch. Now it picks up where it left off.",
	},
	{
		n: 1058,
		date: "2026-12-05",
		text: "Live games: while league mates are watching a game you're playing live, their teams' small logos show in the corner of the score by quarter, so you can see who's watching.",
	},
	{
		n: 1057,
		date: "2026-12-05",
		text: "3D games on phones: coming back to the app in the middle of a game no longer makes the picture blurrier for the rest of the game and the next few days. The phone takes a few seconds to wake back up after you leave, and the game used to take that slow start as a sign it had to draw fewer pixels.",
	},
	{
		n: 1056,
		date: "2026-12-05",
		text: "Live games: the \"Watching ...'s live sim\" line above the 3D court is gone. Watching a league mate's game, Leave is now on the court with its other buttons (tap the picture to bring them up).",
	},
	{
		n: 1055,
		date: "2026-12-05",
		quiet: true,
		text: "Player pictures now show each team's real collar shape: a V-neck is a V, a round neck is round, a square-cut neck is square, matched to that year's real jersey. The collar still sits at the same height on the neck as before. If a team's collar looks unchanged, the league owner can press Apply Team Info in League Settings.",
	},
	{
		n: 1054,
		date: "2026-12-05",
		text: "Opening a league you haven't played since this week's college updates can take a while in a big league, because the game rebuilds how it finds your saved box scores and players. The league list now says \"Updating league data, keep the app open\" while that runs. Closing the app in the middle starts it over, so let it finish once and it won't happen again.",
	},
	{
		n: 1053,
		date: "2026-12-05",
		text: "If a league sits loading after you tap Play, a Copy log button now shows up on the league list after a few seconds (and on the error page if it fails). Send what it copies to the league's owner so the problem can be found. A league that hits a passing Safari storage hiccup while opening now tries again once by itself.",
	},
	{
		n: 1052,
		date: "2026-12-05",
		text: "3D games: more of every game is now played with the moves learned from NBA tracking. Possessions that end in a turnover, a blocked shot, a shooting foul or a foul on the man with the ball used to be acted out by the old scripted plays, which could leave a man wide open under the basket with nobody near him and then have him throw it away. They now play out like every other possession, with the man who blocks, fouls or strips him coming over in time.",
	},
	{
		n: 1051,
		date: "2026-12-05",
		text: "3D games run smoother on phones with 3D Heads on. The finest version of each player's hair, only used in close-ups, is now made when he is first seen that close instead of being kept all game, which gives back about a third of the graphics memory the new hair added. The hair looks exactly the same.",
	},
	{
		n: 1050,
		date: "2026-12-05",
		text: "3D games: cutters and big men now catch the ball in stride and go straight up with it, like NBA players on cuts and dump-offs. About one in five shots at the rim is now finished right off the catch (it was almost none), the hands come up for the pass as he goes in, and the defender gets beaten on the cut like he would in a real game.",
	},
	{
		n: 1049,
		date: "2026-12-05",
		text: "3D games: players' heads are back to their old, bigger size, so their faces read from the broadcast camera again. Necks and long hair are back as they were too.",
	},
	{
		n: 1048,
		date: "2026-12-05",
		text: "3D games: players' heads are a little bigger again, about a sixth and a half of their height (they were a seventh), with their hair, beards and faces growing along with them and a slightly fuller neck.",
	},
	{
		n: 1047,
		date: "2026-12-05",
		text: "League Settings has a new Apply Player Photos button: it puts the photos and faces from Player Photos in Global Settings on the players of a league you already have (before, they only went into new leagues).",
	},
	{
		n: 1046,
		date: "2026-12-05",
		text: "3D games: players driving to the basket now beat their defender like NBA players do. Instead of running straight into the man in front of them, drivers get by him or go around him and he has to chase from behind, so more layups and dunks go up with a step of room (about 69 in 100 shots at the rim have a defender within 3 feet, was 75; the NBA is 62).",
	},
	{
		n: 1045,
		date: "2026-12-05",
		text: "3D games: the last 53 Nike jerseys (2017 on) that had no real photo to measure now use the real Nike neck too, taken from the other teams' measured Nike jerseys. Press Apply Team Info in League Settings to use them.",
	},
	{
		n: 1044,
		date: "2026-12-05",
		text: "3D games: defenders no longer end up right on top of every shooter. The man guarding the shooter now stays as close as NBA defenders really did on that kind of shot, so more jumpers and threes go up with a little room, like real ones (about 40 in 100 shots have a defender within 3 feet, was 45; the NBA is 34).",
	},
	{
		n: 1043,
		date: "2026-12-05",
		text: "3D games: passers wait for the passing lane to open, like NBA players do. If a defender is sitting in the way, the ball handler holds it a beat, and if the lane stays shut he looks for someone else instead of throwing it into the defender.",
	},
	{
		n: 1042,
		date: "2026-12-05",
		text: "3D games: 55 more real jerseys (Kings, Royals, Spurs, Raptors, Jazz and Wizards/Bullets, old and new) now have the neck cut of the real one, measured from photos: shape, depth and trim width. Press Apply Team Info in League Settings to use the new necks.",
	},
	{
		n: 1041,
		date: "2026-12-05",
		text: "3D games: 66 more real jerseys (Thunder, SuperSonics, Magic, 76ers, Suns and Trail Blazers, old and new) now have the neck cut of the real one, measured from photos: shape, depth and trim width. Press Apply Team Info in League Settings to use the new necks.",
	},
	{
		n: 1040,
		date: "2026-12-05",
		text: "3D games: 67 more real jerseys (Heat, Bucks, Timberwolves, Hornets, Pelicans and Knicks, old and new) now have the neck cut of the real one, measured from photos: shape, depth and trim width. Press Apply Team Info in League Settings to use the new necks.",
	},
	{
		n: 1039,
		date: "2026-12-05",
		text: "3D games: players' heads are smaller on their bodies, about a seventh of their height (a real player's is about an eighth), with their hair, beards and faces scaled along with them and a slimmer neck under them. Long hair still falls to the shoulders and down the back.",
	},
	{
		n: 1038,
		date: "2026-12-05",
		text: "3D games: 80 more real jerseys (Rockets, Pacers, Clippers, Braves, Lakers and Grizzlies, old and new) now have the neck cut of the real one, measured from photos: shape, depth and trim width. Press Apply Team Info in League Settings to use the new necks.",
	},
	{
		n: 1037,
		date: "2026-12-05",
		text: "3D games: long haircuts now have real grown hair that hangs down onto the shoulders and back instead of being painted on: long flowing hair parted in the middle, long curls with a fringe, long waves, a high ponytail, a bob to the jaw with a fringe, a long bob, shoulder-length waves, very long straight hair, hair tucked behind the ears, hair swept over one shoulder, an A-line with a lock over one eye, and a short swept-up cut.",
	},
	{
		n: 1036,
		date: "2026-12-05",
		text: "3D games: dreads and cornrows now have real grown hair. Dreads are round twisted locs pulled up and tied on top of the head with their ends sprouting out, and cornrows are braids running straight back with skin showing between the rows. High tops are now even all over instead of blotchy, and the high top with a part has a clean shaved line on the side instead of a hole. Faux hawks have short hair on the sides and a real peaked ridge, and the spiky cuts look different from each other: tall spikes all over, short spikes, or just the front spiked up.",
	},
	{
		n: 1035,
		date: "2026-12-05",
		text: "3D games: 43 more real jerseys (Cavaliers, Mavericks, Nuggets, Pistons and Warriors, old and new) now have the neck cut of the real one, measured from photos: shape, depth and trim width. The neck trim on every jersey is also smoother, and the little point where the trim met the shoulder strap is gone. Press Apply Team Info in League Settings to use the new necks.",
	},
	{
		n: 1034,
		date: "2026-12-05",
		text: "3D games: eight more haircuts now have real grown hair instead of hair painted on like a helmet: the side part, the middle part, hair combed back, the swept fringe, both shaggy cuts, the messy cut and the short fringe. The hair lies the way it is combed, with a real part line and soft ends where it meets the forehead.",
	},
	{
		n: 1033,
		date: "2026-12-05",
		text: "3D games: the five curly haircuts from yesterday's update no longer look alike. Loose curls are a longer, shaggier mop, tight curls are neat and round, the sponge twists stand up in little twists, and the blowout sits tall on top.",
	},
	{
		n: 1032,
		date: "2026-12-05",
		text: "3D games: twelve more haircuts now have real grown hair. Afros are a round ball of soft coiled hair, high tops stand up flat on top with straight sides (one with a slanted top and a part shaved in, one with faded sides), and the spiky cuts are gelled into real spikes: spiked up, short spikes, splayed out wide, a spiky fringe, messy, and two faux hawks.",
	},
	{
		n: 1031,
		date: "2026-12-05",
		text: "3D games: teammates out at the three-point line stop standing on top of each other. Two players no longer park in the same corner or stand a step apart up the sideline; they spread out as NBA players do, and if two end up close, one moves on within a second or so.",
	},
	{
		n: 1030,
		date: "2026-12-05",
		text: "3D games: jersey necks are cut the way each real jersey's is, narrow and high ones included, with the trim all the way round. No more trim streaks running down the chest or skin showing through under the collar. Hawks, Celtics, Nets, Hornets and Bulls jerseys now have necks measured from real photos (press Apply Team Info in League Settings to get them).",
	},
	{
		n: 1029,
		date: "2026-12-05",
		text: "3D games: five more haircuts now have real grown hair instead of hair painted on like a helmet: loose curls, tight curls, both curly tops with faded sides, and the blowout fade. Their faded sides thin out to skin the way a barber fades them.",
	},
	{
		n: 1028,
		date: "2026-12-05",
		text: "Face pictures wear the jersey where they used to again, its neck down at the faces' own depth instead of right up under the chin.",
	},
	{
		n: 1027,
		date: "2026-12-05",
		text: "3D games run smoother on phones. Working out where every player is and which way he faces takes about a third less time each frame and leaves less memory to clear, so a phone that is warm or short on memory drops fewer frames. Every player is in exactly the same place as before.",
	},
	{
		n: 1026,
		date: "2026-12-05",
		text: "3D games: steals now look like real NBA steals. Most are a pass jumped in its lane by a defender who reads it and runs into it, sometimes tipping it ahead and running it down, instead of a short pass handed straight to a man standing next to the passer.",
	},
	{
		n: 1025,
		date: "2026-12-05",
		text: "3D games: after a layup, dunk or post basket, the player taking the ball out grabs it as it drops out of the net, or off its first bounce, instead of leaving it bouncing under the basket while everyone stands around it.",
	},
	{
		n: 1024,
		date: "2026-12-04",
		text: "3D games run smoother on phones with 3D Heads on. The new real hair takes half the memory it did, and the page no longer keeps a second copy of it once it is on the graphics card, so phones stop stalling mid-game to clear memory. The hair looks exactly the same.",
	},
	{
		n: 1023,
		date: "2026-12-04",
		text: "3D games: the player who ends up with an offensive rebound now drifts in toward the basket as the shot goes up, the way real crashers do, instead of waiting out by the three-point line. Fewer rebounds get tipped all the way out to the perimeter, and long offensive rebounds are about as common as in the NBA.",
	},
	{
		n: 1022,
		date: "2026-12-04",
		text: "3D games: the crowd no longer moves as one block. Each fan gets up, waves and claps at his own moment and his own pace, so a big home basket ripples through the seats instead of everyone flipping at once. Fans in the visitors' colors now stand and cheer for their own team's big plays and stay seated for the home team's.",
	},
	{
		n: 1021,
		date: "2026-12-04",
		text: "3D Heads: short haircuts and fades are real hair now, like curly hair. Short cuts, crops, buzz cuts and the horseshoe around a bald top are groomed strand by strand, and fades thin out to skin at the sides and the back of the neck. Waves show real ridges around the crown.",
	},
	{
		n: 1020,
		date: "2026-12-04",
		text: "3D games: players' bodies show again on iPhones (since the last update only their heads did).",
	},
	{
		n: 1019,
		date: "2026-12-04",
		text: "Every real jersey's neck is now cut like the real one: its shape (V, scoop or crew), how deep and wide it is, and its trim, in 3D games and on player faces. Faces wear their jersey higher up on the neck, as in real headshots. Press Apply Team Info in League Settings once to get the new necks.",
	},
	{
		n: 1018,
		date: "2026-12-04",
		text: "3D games: rebounds play out like real ones. A missed shot now comes off the rim toward a spot the man who gets the rebound can really reach, so the defender with inside position wins his boards instead of an offensive player flying in from nowhere past him. Rebounders move at a real pace, men near the ball go up or reach for it, long rebounds and tip-outs happen, and a ball that hits the floor gets chased instead of watched.",
	},
	{
		n: 1017,
		date: "2026-12-04",
		text: "3D games: every team now plays its home games in the same real arena Boston does, the Loge, box seats, Balcony, Rafters and floor seats behind the baskets, until its own arena is built. Each team keeps its own seat colors and scoreboard.",
	},
	{
		n: 1016,
		date: "2026-12-04",
		text: "3D games: ball handlers work their man with dribble moves far more often, and how often goes with their dribbling rating. A great handler sizing up his man or setting up a drive throws a crossover, a between-the-legs or a behind-the-back every few seconds, often two in a row; an average one a little less; a big man who can barely dribble keeps it as simple as before.",
	},
	{
		n: 1015,
		date: "2026-12-04",
		text: "Boston home games are played in a 3D copy of Boston's real arena, built from photos of it: the Loge, the box seats, the Balcony, the Rafters and the roof, with all-black seats and no screens round the floor. Behind each basket are its floor seats: rows of black chairs and a row of tables between the courtside seats and the Loge.",
	},
	{
		n: 1014,
		date: "2026-12-04",
		text: "3D games: defenders don't leap at a shot from way off the play any more. Only a man right on the shooter goes up to contest it; one across the lane or out on the wing stays down.",
	},
	{
		n: 1013,
		date: "2026-12-04",
		text: "3D Heads: curly hair is real hair now. Each curl is groomed strand by strand and laid over the player's own head in layers, stopping at his hairline, so it reads as a soft curly mass up close and from the broadcast camera. Other haircuts follow.",
	},
	{
		n: 1012,
		date: "2026-12-04",
		text: "Faces on past seasons wear the jersey their team wore that season. A 2005 Celtic on his 2005 player page, game log, playoff series, season review or Compare Players wears the 2005 Celtics jersey (no Nike swoosh), not today's. Old replays dress the teams the same way. If a past season still shows today's jersey, press Apply Team Info in League Settings once.",
	},
	{
		n: 1011,
		date: "2026-12-04",
		text: "3D games with 3D Heads on run smoother on phones from the middle of a game on. Each player's head was kept twice, once by the page and once by the graphics card, and that extra memory made the phone stop to clean up about once a second. The page now lets go of its copy once the head is on the card. Heads look exactly the same.",
	},
	{
		n: 1010,
		date: "2026-12-04",
		text: "Smart CPU: rebuilding teams value their good young players more. A bad team now counts the seasons it is building toward, when he and its other young players will be in their primes, so it is much slower to trade him to a contender for more picks and wants to re-sign him when his deal ends. In test leagues, teams that think this way won more and spent fewer seasons at the bottom.",
	},
	{
		n: 1009,
		date: "2026-12-04",
		text: "Team banners on Team History and under the finals in the playoff bracket are as tall as the game's own banners, so a wide one (like the Bucks' titles) is wide enough to read. A team that hangs several titles on one banner shows each title on its own.",
	},
	{
		n: 1008,
		date: "2026-12-04",
		text: "3D games are lighter on phones: the players' bodies take about 2 ms less of each frame on the graphics card, with the picture exactly the same.",
	},
	{
		n: 1007,
		date: "2026-12-04",
		text: "3D heads: every nose is built like a real one now. A bridge that rises from between the eyes and rounds over into the cheeks, a tip with real shape to it, nostril wings with a soft crease round them, real nostrils underneath, and the soft shadow a nose casts on the lip under the arena lights. Each player keeps his own nose: big, small, wide, long or turned up.",
	},
	{
		n: 1006,
		date: "2026-12-04",
		text: "3D heads: the lines on a player's face are real creases in his skin now, not drawn on. Smile lines, bags under the eyes, crow's feet, frown lines and forehead lines sit exactly where his face has them and catch the light like real wrinkles. Blush is a soft flush and freckles are real freckles. Faces are fuller and rounder too: the face wraps around instead of sitting flat, the bridge of the nose rises from between the eyes instead of a hole there, and cheeks have the soft fullness of a real (lean) face.",
	},
	{
		n: 1005,
		date: "2026-12-04",
		text: "Team History and the playoff bracket show a team's championships and retired numbers on its real banners too, the same ones that hang in its arena.",
	},
	{
		n: 1004,
		date: "2026-12-04",
		text: "3D arenas: the banners in the rafters look like each real team's. Titles, conference and division banners and retired numbers hang in the shape, colors and lettering each team really uses, with the real trophy where a team shows one. New leagues get them, and an existing league gets them after Apply Team Info in League Settings.",
	},
	{
		n: 1003,
		date: "2026-12-04",
		text: "3D games: after a jump shot goes up, players now crash the boards like NBA players. Defenders near the paint go to the rim and box out, the shooter's teammates inside follow the shot in while the ones outside get back, and better rebounders get closer, instead of everyone standing where they were as it came off the rim.",
	},
	{
		n: 1002,
		date: "2026-12-04",
		text: "3D games run smoother on phones while the clock is running. When only the clock changes, the scoreboard over center court now redraws just the clock instead of the whole screen. And a phone only keeps a lower-detail picture for later games if it clearly cut the stutters, so games stay sharp.",
	},
	{
		n: 1001,
		date: "2026-12-04",
		text: "3D heads have real skulls and jaws. Heads are as deep front to back as a real person's, not flat, and each one has a real jawline from below the ear to the chin, with the neck showing behind it.",
	},
	{
		n: 1000,
		date: "2026-12-04",
		text: "3D heads: beards, goatees, mustaches and sideburns are real hair now, not drawn on the face. Each style grows out of the skin the way it would on a real person: full beards wrap under the jaw, long ones hang, braided beards have beads in the team's colors.",
	},
	{
		n: 999,
		date: "2026-12-04",
		text: "3D games: layups look like the real thing. A player takes a long last step, drives his knee up, reaches all the way to the glass and keeps his eyes on the rim through the air. Finger rolls, reverses, power layups off a jump stop and scoops come in as often as NBA players use them, picked by how fast he comes in, the angle he comes from and his ratings.",
	},
	{
		n: 998,
		date: "2026-12-04",
		text: "New 3D heads in 3D games (Global Settings, 3D Heads: 3D). Each player's head is built around his own face drawing, so he looks just like his picture from the front, and his nose is a real 3D nose that matches the one drawn. The old sculpted heads are gone; if you had them on, you have the new ones.",
	},
	{
		n: 997,
		date: "2026-12-04",
		text: "3D games on phones stay sharper. When a game stutters for a second, the picture can drop to less detail to keep up. It now only starts your next games at that lower detail if the game actually ran smoother for it.",
	},
	{
		n: 996,
		date: "2026-12-04",
		text: "Smart CPU plays the COLA and Tiered lotteries smarter: under Tiered, CPU teams now count each team's bonus balls when they value picks, and with any lottery a team that gains more from a better pick than from a win rests its hurt players instead of risking them. Under COLA, a CPU team can now opt out of the draw when saving its points for a better draft is worth more. Healthy players always play.",
	},
	{
		n: 995,
		date: "2026-12-04",
		text: "3D games: step-backs, side-steps and hesitations before a jump shot show up in games now. A player drives into his man and hops back to his spot, or hesitates and then rises, about as often as real NBA players do, and his defender is left a step behind when he shoots.",
	},
	{
		n: 994,
		date: "2026-12-04",
		text: "3D games on phones are sharp again: a game that slowed just before the page reloaded could leave the picture drawn at half its detail for days, which looked foggy.",
	},
	{
		n: 993,
		date: "2026-12-04",
		text: "3D games: players move more like real NBA players and less like spiders. Only the man guarding the ball gets down in a defensive stance now. Everybody else stays up on his feet, side-stepping or walking back. The stance itself is higher, with the hands low and out instead of both arms held up wide, matched to real defenders on broadcast film.",
	},
	{
		n: 992,
		date: "2026-12-04",
		text: "Sportsbook futures look like a real book's. Prices sit on round numbers (+5000, not +5070), the title board runs to +100000, and the long shots are spread out by their win totals instead of half the league sitting together at +30000. A team is never a shorter price to win the title than to win its conference. The odds themselves were checked against 102 simulated seasons and came in where the book puts them.",
	},
	{
		n: 991,
		date: "2026-12-04",
		text: "Nightly Recap videos load much faster. Each game's quarters now get ready at the same time instead of one after another, quarters with no recap plays are skipped, and the next two games get ready while you watch, so the plays run back to back with no black screen in between. If the first game isn't ready yet, its GAME RECAP card stays up until it is.",
	},
	{
		n: 990,
		date: "2026-12-03",
		text: "3D games: how full the arena is and how loud the crowd gets now follow the home team's hype. A team the town is behind packs the building and has it on its feet for big plays; a team with low hype plays to empty seats in the corners, the ends and the upper deck, fewer fans stand up and clap, and more of them sit on their phones. Playoff games stay close to full. It starts with games played from now on.",
	},
	{
		n: 989,
		date: "2026-12-03",
		text: "The player in the Gear preview (Customize Player and Team Gear) is much sharper: no more blocky edges or blurry lettering, and the close-up views (Top, Legs, Feet) stay crisp. On a computer the preview is bigger too.",
	},
	{
		n: 988,
		date: "2026-12-03",
		text: "More from the latest Basketball GM update: games sim a bit faster, Sign and Release buttons can't be pressed twice by a quick double tap, new real player leagues use updated ratings, and awards in real player leagues are fixed for old seasons and ties.",
	},
	{
		n: 987,
		date: "2026-12-03",
		text: "New in League Settings > Players: Jersey Numbers. Pick which numbers new players can get and how common each one is, for every position or one list for all. From the latest Basketball GM update.",
	},
	{
		n: 986,
		date: "2026-12-03",
		text: "Real team courts: the paint under each basket is fixed on 34 floors. The Trail Blazers' stripes run straight again instead of bending into zigzags, and the Hornets' honeycomb, the Nuggets' logo, the Nets' and Raptors' herringbone, the Jazz and Hawks paint and the old Celtics parquet are whole under the rim. It shows on its own the next time a game loads.",
	},
	{
		n: 985,
		date: "2026-12-03",
		text: "Playoff series page: the round name at the top and the series score box now open that season's playoff bracket.",
	},
	{
		n: 984,
		date: "2026-12-03",
		text: "Tiered lottery: the Draft Lottery page shows each team's bonus (+12.5%, +25%...) next to its chances.",
	},
	{
		n: 983,
		date: "2026-12-02",
		text: "New Draft Type in League Settings: Tiered lottery. Every team that misses the conference finals is in a draw for the top 7 picks, with balls by record: the worst 7 get 10 each, the next 7 get 7, then 4, 2 and 1 for the next three groups of 4. The other lottery teams pick by record after that, then the conference finals losers, the Finals loser and the champion. Each straight year a team goes without a top 7 pick or a conference finals trip adds 12.5% more balls, with no cap, until one of those happens. It's off unless a league picks it, and CPU teams value draft picks by its odds.",
	},
	{
		n: 982,
		date: "2026-12-02",
		quiet: true,
		text: "New Draft Type in League Settings: Tiered lottery. Every team that misses the conference finals is in a draw for the top 7 picks, with more balls the earlier it went out: 10 or 7 for non-playoff teams, 4 or 2 for first round losers, 1 for second round losers. The rest of the lottery teams pick in order after that. It's off unless a league picks it, and CPU teams value draft picks by its odds.",
	},
	{
		n: 981,
		date: "2026-12-02",
		text: "Realistic mode is gone. Every league now plays by the game's normal free agency, re-signing and trade rules, with no restricted free agents or offer sheets. Smart CPU (League Settings, Difficulty) works as before, and leagues that still had realistic mode on switch to the normal rules.",
	},
	{
		n: 980,
		date: "2026-12-02",
		text: "3D games: fixed a freeze right after the final horn. When a timeout was called in the last seconds and the game ended before the coaches were back in their spots from the huddle, the game stuck at the horn with errors piling up. Now the coaches head over to each other from wherever they are.",
	},
	{
		n: 979,
		date: "2026-12-02",
		text: "3D games: jump shots are rebuilt from real NBA film. The ball comes up from the hip close to the body, is let go at the top of the jump, the legs bend and hang naturally in the air, and the guide hand comes down out to the side. Every player has a jumper of their own from their ratings (great shooters smooth and quick, tall players a high release, poor shooters a push shot), and fadeaways are rebuilt the same way, off two feet or one. Fadeaways and turnarounds now come mostly from bigger players, about as often as in real NBA tracking.",
	},
	{
		n: 978,
		date: "2026-12-02",
		text: "3D games: the defender on a shooter now closes out on him like NBA defenders do. When the ball swings to an open man, his defender sprints at him as he gets ready to shoot and arrives as the shot goes up, instead of jogging over or stopping short a few feet away.",
	},
	{
		n: 977,
		date: "2026-12-02",
		text: "Live games: the header bar over the 3D game no longer shows the teams' cities, just their names and records. On phones that also stops the city from sitting low in the corner.",
	},
	{
		n: 976,
		date: "2026-12-02",
		text: "3D games: names and numbers on the backs of jerseys are a bit smaller again, sized like real ones against the length of the back, between how they looked before and the big ones from earlier today.",
	},
	{
		n: 975,
		date: "2026-12-02",
		text: "The Nike logo on real team jerseys is never cut off anymore. 33 jerseys whose swoosh had lost its hook or ran into the armhole have it whole again, and on player pictures a pale gray swoosh, a pinstriped Magic jersey, or a patch next to the logo no longer breaks it up or covers it. Load the latest Team Info and press Apply Team Info to see it.",
	},
	{
		n: 974,
		date: "2026-12-02",
		text: "3D games: the postgame interview is cleaned up. The camera now stands on the floor in front of the courtside seats instead of behind them, so fans no longer smear across the picture, the shot is a tighter chest-up view of the player and the reporter on phones and desktop, and the game ball is no longer left lying in the background.",
	},
	{
		n: 973,
		date: "2026-12-02",
		text: "Real team jerseys from the 2017-18 season on now have the league logo on the chest, opposite the Nike logo, where the sponsor patch goes on the real ones. It shows in 3D games and on player pictures. Load the latest Team Info and press Apply Team Info to see it.",
	},
	{
		n: 972,
		date: "2026-12-02",
		text: "3D games: a shooter no longer stops dead when he comes down from his shot. He carries on through the air the way he went up and lands on the move, so layups and runners flow on like real ones. And as a shot goes up, the other players keep their pace until they react to it instead of all pulling up at once.",
	},
	{
		n: 971,
		date: "2026-12-02",
		text: "Player pictures in real team jerseys now fit him like the regular cartoon jersey does: the same width at the shoulders and the same neckline, at every body size, instead of sitting narrower and lower. The trim along the edges is a little wider to match.",
	},
	{
		n: 970,
		date: "2026-12-02",
		text: "3D games: teams now switch baskets at halftime, like the NBA. Each team starts at the end its bench is on and defends in front of its own bench after the break, overtime included. The benches stay put, and the 2D court and shot charts follow along.",
	},
	{
		n: 969,
		date: "2026-12-02",
		text: "3D games: two-digit numbers on the backs of jerseys are no longer too big. They are set a little smaller and narrower, like real ones, so they don't run from armhole to armhole. Single-digit numbers stay the same size.",
	},
	{
		n: 968,
		date: "2026-12-02",
		text: "The Magic's pinstripes now run straight and evenly spaced on their jerseys from 2009 on, in 3D games and on player pictures, and the stray pieces of old collar on the Timberwolves' jerseys from 2018 on are gone. Load the latest Team Info and Apply Team Info to see it.",
	},
	{
		n: 967,
		date: "2026-12-02",
		text: "Player pictures in real jerseys look cleaner at small sizes: thin trim stripes that used to blur together are now drawn as fewer, wider ones. The Nike logo is also whole again on 97 current-day jerseys instead of cut off at the armhole, in 3D games too. Load the latest Team Info and Apply Team Info to see it.",
	},
	{
		n: 966,
		date: "2026-12-02",
		text: "3D games: when a shot goes up, the other players no longer all lurch into motion at the same instant. Each one now reacts on his own beat, some right away and some a second or so later, the way real NBA players do in tracking data.",
	},
	{
		n: 965,
		date: "2026-12-02",
		text: "3D games: after a shot, players getting back into the play no longer stop dead for a split second mid-stride (it happened about 80 times a game, often to the player bringing the ball up), and they slow into the play instead of running past it and coming back. A player turning out of a backpedal no longer has his planted foot swivel under him, and a player with a pass coming from straight behind him turns the way he's already facing instead of spinning all the way round.",
	},
	{
		n: 964,
		date: "2026-12-02",
		text: "Trade and free-agent press conferences are now on the new 3D engine, in a real press room: the team's backdrop behind a low stage, the table or the lectern, reporters in their rows, TV cameras at the back and photographers crowding the front. Everybody has today's 3D bodies and clothes, the front office in suits and the new players in street clothes or a suit.",
	},
	{
		n: 963,
		date: "2026-12-02",
		text: "Fixed an error that could break pages with player pictures in multiplayer leagues right after the real-jersey pictures update.",
	},
	{
		n: 962,
		date: "2026-12-02",
		text: "Player pictures now wear their team's real jersey, stripes, trim and all, when the league has jersey pictures from Team Info. Teams without one keep the usual drawn jersey. The Celtics, Bulls, Blazers, Knicks, Thunder, Pacers and Wizards jerseys also have the right stripes now, in 3D games too.",
	},
	{
		n: 961,
		date: "2026-12-02",
		text: 'Trade rumors in the News Feed now draw the player in his own team\'s jersey instead of the team that wants him, and the top of the card reads from his team to the team after him with logos, like "SAC/PHI → TOR" when a team is calling about players on several teams.',
	},
	{
		n: 960,
		date: "2026-12-02",
		text: "On a wide screen the live game's header bar now sits over the 3D window only, like on phones, with the score by quarter beside it. Team names show in full whenever they fit.",
	},
	{
		n: 959,
		date: "2026-12-02",
		text: "In 3D games, a pass no longer looks like a player throwing the ball up to himself: whoever catches a pass holds it for a moment before moving it on, and a shooter has the ball in his hands before his jump shot starts instead of catching it at the top of the shot.",
	},
	{
		n: 958,
		date: "2026-12-02",
		text: "Days off on the roster's Team Day picture now show the team's training room, built from real NBA training facility tours: whoever is hurt is in for treatment on the tables with the trainers, and the rest are getting loose in a cold tub, a recliner or stretching on the mat, with the practice court through the window. The All-Star break is spent there too, and about one day off in three they hang out in the locker room instead.",
	},
	{
		n: 957,
		date: "2026-12-02",
		text: "3D games: the names and numbers on the backs of jerseys are bigger, sized like real ones in play, and the same real size on every player. The lettering is twice as sharp up close, and long names still bend round the number.",
	},
	{
		n: 956,
		date: "2026-12-02",
		text: 'The live game\'s header bar now puts the season in front of what game it is, like "2026 Regular Season" or "2026 1st Round · Game 3".',
	},
	{
		n: 955,
		date: "2026-12-02",
		text: "The live game's new header bar now sits right on top of the 3D window with no gap, and its bottom is no longer cut off.",
	},
	{
		n: 954,
		date: "2026-12-02",
		text: "The live game's header is now a bar in the game log's look: each team's half in its colors with its logo, name and record, and in the middle what game it is (regular season, the playoff round and game number, the Play-In) with the series going in, the line and the total. In the Play-In it says what's at stake, like \"Winner is the 7 seed\" or \"Loser is out\". It takes no more room than before, and a little less on phones.",
	},
	{
		n: 953,
		date: "2026-12-02",
		text: "The roster's Team Day picture follows the days between games the way real teams spend them: the postgame locker room only while the game's own day is still on, a recovery day in the locker room after a game with days off ahead and through the All-Star break, the plane the day they fly to a road game, and practice in a gym in that city the day before it. The practice gym's floor is less of a mirror, so a team's own court picture shows clearly, the away locker room no longer opens behind its whiteboard, and the picture no longer holds up the page for a moment now and then.",
	},
	{
		n: 952,
		date: "2026-12-02",
		text: "The team plane on the roster's Team Day picture is rebuilt to look like a real team charter: a white cabin with lights along the bins, leather seats round black-clothed tables up front where the vets play cards with cash, food and a speaker out, rows of blue seats behind, the captain and a flight attendant at the front door, and players in their own street clothes and team hoodies. Day flights have sky in the windows, and the card game is quiet after a loss and loud after a big win.",
	},
	{
		n: 951,
		date: "2026-12-02",
		text: "AI Recaps are set the same on every device: the recap button always opens Claude, and each run covers up to 60 games and 5 days. The AI, Max Games and Max Days options are gone from Global Settings (Max Players stays).",
	},
	{
		n: 950,
		date: "2026-12-02",
		text: "3D games use about half the memory by the fourth quarter, and it no longer keeps climbing as the game goes on, which should keep phones smoother late in games. Nothing on the court looks or moves any differently.",
	},
	{
		n: 949,
		date: "2026-12-02",
		text: "Everybody now gets the same setup on every device: the refreshed look, the classic interface, the scores bar shown, the tabbed live game layout and the new 3D game sim. Those five are gone from Global Settings.",
	},
	{
		n: 948,
		date: "2026-12-02",
		text: "3D games: a player about to pass to a teammate behind him now looks back over his shoulder at him before the ball goes, instead of throwing it without a look.",
	},
	{
		n: 947,
		date: "2026-12-02",
		text: "New in Global Settings: 3D Heads. Pick Sculpted to see players in 3D games with real sculpted heads, each one shaped from the player's face, with 3D hair. It's off (Drawn) unless you turn it on, and it's still being worked on.",
	},
	{
		n: 946,
		date: "2026-12-02",
		text: "3D games: players' legs no longer flicker into a walk for a frame or two between running strides, a player turning this way and that with the ball no longer flips between walking forward and backpedaling, and arms ease out of a tucked position instead of dropping all at once.",
	},
	{
		n: 945,
		date: "2026-12-02",
		text: "The Team Day locker room after your team's game now matches how it went: calm after a loss, happy after a win, a little happier after a playoff win, and after the win that takes a playoff series the whole team is up celebrating, hugging, with the coaches in there with them.",
	},
	{
		n: 944,
		date: "2026-12-02",
		text: "Player pages: in the Ratings table, a rating that went up since the year before is now shaded green and one that went down is shaded red, so a player's progs stand out without comparing numbers. It goes by the numbers shown, so it gives away nothing the table didn't already.",
	},
	{
		n: 943,
		date: "2026-12-02",
		text: "3D games: injured players wearing shorts on the bench no longer look hollow up close. Looking up the legs of the shorts as they sit, you now see their legs inside instead of seeing into and through the shorts.",
	},
	{
		n: 942,
		date: "2026-12-02",
		text: "The Team Day picture on the roster comes up much sooner on iPhones (it could take a minute), and there's no more black box while it gets ready: it fades in once it's ready, and it no longer starts over each time a pick is made in the draft.",
	},
	{
		n: 941,
		date: "2026-12-02",
		text: "3D players: a foot leaving the floor now rises smoothly instead of being thrown up in one frame, and quick steps swing the foot lower. A player turning his head far round to watch the ball now turns his shoulders a little with it instead of twisting only his neck.",
	},
	{
		n: 940,
		date: "2026-12-02",
		text: "3D games: injured players' street clothes on the bench come in more styles: zip-up hoodies, long-sleeve T-shirts, quarter-zips, flannel shirts open over a T-shirt, striped T-shirts and T-shirts with a pocket, track pants with stripes down the legs, cargo pants and shorts with pockets on the thighs, and chinos. Track jackets now have two stripes down each sleeve.",
	},
	{
		n: 939,
		date: "2026-12-02",
		text: "Team Day pictures on the roster no longer slow the page down: the picture waits until the page has loaded and is quiet, gets itself ready in spare moments, and holds still while you scroll, tap or sim. After your team's game it now shows the team in the locker room after the game, with the score, and a day of flying always shows the plane.",
	},
	{
		n: 938,
		date: "2026-12-02",
		text: "3D games run smoother, most of all from the courtside, baseline, corner and end cameras: the stands, seats and fans are now drawn only where the camera is looking, about half the work for the graphics card on those cameras. The picture is the same.",
	},
	{
		n: 937,
		date: "2026-12-02",
		text: "3D games: the rims and nets are easier to see from the game cameras, most of all on phones. From far away the orange rim and the net's cords keep a little more thickness on the screen and the net is a brighter white. Up close they look exactly as before.",
	},
	{
		n: 936,
		date: "2026-12-02",
		text: "3D players: running back up the floor with the ball behind them, players now glance back over their shoulder at it every second or so instead of only ever looking straight ahead. The head turns round smoothly and stays over the same shoulder for the whole look, even if the player turns under it.",
	},
	{
		n: 935,
		date: "2026-12-02",
		text: "3D games: no more players sitting inside each other on the bench. On a team with more than 15 players, everyone off the floor now gets an empty chair of his own. Players also step out in front of the bench instead of walking through their teammates' knees, each sub kneels in his own spot at the scorer's table, and the bench walks out to huddles and back without bumping into each other.",
	},
	{
		n: 934,
		date: "2026-12-02",
		text: "3D games: injured players sitting on the bench in their street clothes now rest their hands on their knees, fold their arms and clasp their hands on top of their trousers instead of sinking into them.",
	},
	{
		n: 933,
		date: "2026-12-02",
		text: "3D games: jumping ahead in a game, a recap clip and a highlight now show exactly what happened, the same as watching it straight through and the same on every device, down to every player's steps and the way the ball turns. Before, players' legs could be out of step after a jump, and a clip from the first seconds of a quarter could have some players facing the wrong way.",
	},
	{
		n: 932,
		date: "2026-12-02",
		text: "3D games: injured players on the bench can now wear jackets too, all built in Blender: a track jacket, a bomber, a puffer, a varsity jacket, a jean jacket open over a tee and a puffer vest over a long-sleeve shirt, each in its own colors. Sitting down, the bottom of every top now hangs over the waistband instead of the trousers showing through it.",
	},
	{
		n: 931,
		date: "2026-12-02",
		text: "3D arena: the fans in the seats along the floor and the people working behind the scorer's table are now real 3D people made in Blender too, like the crowd in the stands. The fans sit, stand, clap and wave in their chairs, and seen from behind they show their backs. At the table they work at their laptops, some with headsets on.",
	},
	{
		n: 930,
		date: "2026-12-02",
		text: "3D players: going up to contest a shot or reach in, a player leaves the floor off his toes smoothly instead of a foot dropping flat in one frame. A player who has the ball knocked away as he starts to dribble no longer has both hands thrown off it in one frame.",
	},
	{
		n: 929,
		date: "2026-12-02",
		text: "3D arena: the crowd in the stands is now real 3D people made in Blender instead of drawn ones. Men, women and kids of every build, in team jerseys, T-shirts, jackets and suits, sitting, standing, clapping, waving their arms and towels, and holding up their phones as the game goes.",
	},
	{
		n: 928,
		date: "2026-12-02",
		text: "Trading cards: Big Season cards. A player gets one for a season of 30 points, 13 rebounds, 10 assists, 2.5 steals or 2.5 blocks a game, for 2,000 points or 300 threes, for averaging a triple-double and for a 50-40-90 season. The marks are lower in leagues with shorter seasons or shorter games. They have their own foil and their own filter on the Trading Cards page.",
		cards: true,
	},
	{
		n: 927,
		date: "2026-12-02",
		text: "3D arena: the upper deck's way out is now at the bottom of each section, like a real arena. Every section has a lit tunnel cut in under its first few rows, with railings round it and an EXIT sign, so fans in the top row walk down the stairs to row 1 to leave. The doorways at the very top are gone.",
	},
	{
		n: 926,
		date: "2026-12-02",
		text: "3D games: players no longer slide across the floor faster than anyone can run to get to a catch or a shot. A player who can't make it in time gets there a moment late, running as hard as he can.",
	},
	{
		n: 925,
		date: "2026-12-02",
		text: "3D players: a player spinning round no longer puts a foot down pointing behind him. It lands as far round as his hips turn, and he pivots on it. Going up for a layup or a rebound, his feet rise with him instead of a foot being thrown up to his knee in one frame, and coming down they ease back to the floor.",
	},
	{
		n: 924,
		date: "2026-12-02",
		text: "Trading cards: two more kinds of cards. A Team Leader card goes to each team's leader in points, rebounds and assists a game. A Final Season card comes with the last season of a player who retires after twelve years or more in the league, or after fewer if he was ever an All-Star. Each has its own foil, and the Trading Cards page has a filter for each.",
		cards: true,
	},
	{
		n: 923,
		date: "2026-12-02",
		text: "3D games run smoother on phones. Players far enough from the camera are now drawn with simpler shapes that look the same at that size, which takes a big load off the phone's graphics chip. Up close they keep all their detail.",
	},
	{
		n: 922,
		date: "2026-12-02",
		text: "3D games: the game clock now runs at real speed the whole game, instead of slowing down or stopping while the play catches up to the play-by-play. Late in close games, the team that needs to foul goes after its man while a missed shot is in the air, so the foul comes right after the rebound like in a real game.",
	},
	{
		n: 921,
		date: "2026-12-02",
		text: "Trading cards: the seasons before 2019 now change their look from year to year too, with six new designs. Album (a photo held in an album by corner mounts, the name on label tape) and Newsprint (a clipping from the sports page) take turns with Classic up to 1988. Zigzag (loud shapes and a tilted name slab) and Marble (polished stone and a gold-lettered plaque) take turns with Hardwood from 1989 to 2002. Carbon (woven carbon, a metal bezel and a brushed nameplate) and Facet (the team's color cut into facets) take turns with Chrome from 2003 to 2018.",
		cards: true,
	},
	{
		n: 920,
		date: "2026-12-02",
		text: "3D games: injured players on the bench now wear real everyday clothes built in Blender: a hoodie, crewneck or tee over joggers, jeans or shorts, each player in his own outfit every game. Sitting down, the top hangs over the waistband the way real clothes do.",
	},
	{
		n: 919,
		date: "2026-12-02",
		text: "3D scenes on phones stay sharp when the slowdown isn't the picture's fault. The picture is only drawn smaller when the phone's graphics chip is actually busy, so scenes like the team's day on the roster no longer go blurry for nothing. Phones that had gone blurry are back to the sharp picture.",
	},
	{
		n: 918,
		date: "2026-12-02",
		text: "3D games: the top of the arena is now built out in Blender. Every aisle at the top of the upper deck leads through a real doorway to a lit concourse with a red EXIT sign over it (and there is one in each tunnel down low), the upper-deck aisles have handrails, the corners are full of seats with normal aisles instead of wide empty steps, and you can now see the roof's steel, the catwalk with its speakers, and the pipe the banners hang from.",
	},
	{
		n: 917,
		date: "2026-12-01",
		text: "3D games: no more big smeared streak of team colors cutting across the arena from the Courtside camera and other low cameras. It showed up in arenas with banners in the rafters: the score on the ribbon along the upper deck was drawn stretched down to the floor.",
	},
	{
		n: 916,
		date: "2026-12-01",
		text: "3D games: jerseys and shorts on players far from the camera no longer sparkle with stray specks of color. The team's lettering and trim are now shrunk smoothly with distance, so they stay clean from far away and look the same as before up close.",
	},
	{
		n: 915,
		date: "2026-12-01",
		text: "3D games: after a pass, a shot or a catch, players' hands now come back down at a natural pace instead of flying down in a couple of frames; a knee no longer jumps across when a player turns right round on a planted foot in a backpedal or a box-out; and a pass made on the run no longer kicks a knee out as he goes back into his run.",
	},
	{
		n: 914,
		date: "2026-12-01",
		text: "3D games: jerseys no longer look like they have colored shoulders from far away. A Celtics white jersey showed green across the top of the shoulders when the camera was pulled back. Players far off now keep the same thin trim along the neck and armholes they have up close.",
	},
	{
		n: 913,
		date: "2026-12-01",
		text: "3D games on phones stay sharp: the picture is only drawn smaller when that actually makes the game smoother. If it doesn't help, the picture goes back to full sharpness. Phones that had been stuck on a blurrier picture are back to the sharp one.",
	},
	{
		n: 912,
		date: "2026-12-01",
		text: "3D games: names on the back of jerseys are now set like real ones, in tall narrow letters round a curve over the number. A long name like Alexander-Walker bends down either side of the number instead of being squeezed flat, the number sits a little lower to leave room for it, and a name stays under the league logo some jerseys have below the collar.",
	},
	{
		n: 911,
		date: "2026-12-01",
		text: "Trading cards: each season's set now has its own look, so a player's cards change from year to year. Five new designs join Clean for the seasons from 2019 on: Rafters (the team's banner hanging beside the player), Arch (cream stock with an arched window), Mesh (a jersey with a stitched name tag), Disc (a round portrait on white) and Slate (dark, with the season's numbers on the front). 2026 stays Clean, 2027 is Rafters, and after six seasons the looks come round again.",
		cards: true,
	},
	{
		n: 910,
		date: "2026-12-01",
		text: "3D games: a team's own jersey picture no longer shows white (or any other color) patches coming through at the neck and armholes. The jersey's edges now always carry a clean trim along where the jersey really ends, the inside of a jersey or shorts is the picture's own color instead of the team's, and the body under the jersey no longer shows a second collar above the real one.",
	},
	{
		n: 909,
		date: "2026-12-01",
		text: "Team Day pictures on the roster: after a win the team plane's card table has money on it, a speaker and takeout. On some road game days the team rides its bus to the arena, some nights it arrives in its hotel's lobby, and practice on the road is in a local college's gym. The picture now also fits on phones, with a slightly smaller team logo next to it.",
	},
	{
		n: 908,
		date: "2026-12-01",
		text: "3D games: players' hips no longer drop and pop back up in a frame when a foot planted far out lifts, lands or leaves the floor; a defender backing off at an angle side-steps instead of backpedalling; arms no longer swap sides as a move starts off a player's last steps; and the picture no longer stalls for a moment just after a cut to a key play.",
	},
	{
		n: 907,
		date: "2026-12-01",
		text: "3D games: players now play to their ratings. Learned from real NBA tracking of players with known ratings, stars keep the ball longer, attack more and get deeper into the defense, while low-rated players move it on quickly; spacing, screens and movement read every man's ratings too.",
	},
	{
		n: 906,
		date: "2026-12-01",
		text: "3D games: long last names on the back of jerseys now always fit between the armholes, so the first and last letters no longer disappear into a thick armhole trim (Charlotte's, for one).",
	},
	{
		n: 905,
		date: "2026-12-01",
		text: "3D games: the photographers' spots behind each basket are now marked out in real tape on the floor, dark on a light floor and light on a dark one, instead of being drawn on.",
	},
	{
		n: 904,
		date: "2026-12-01",
		text: "Trading cards: a season now brings players more kinds of cards besides their own. There are milestone cards (10,000 career points and the like), big-game cards (50-point games, quadruple-doubles and the other Statistical Feats), playoff cards named for how far the team went, draft pick cards for rookies in the uniform of the team that picked them, and traded cards in the uniform of the team a player left in mid-season. Each kind has its own look, and the Trading Cards page has a filter for each.",
		cards: true,
	},
	{
		n: 903,
		date: "2026-12-01",
		text: "3D games: the light on the floor is now worked out in Blender, so the floor falls into shade under the benches, the scorer's table, the courtside seats and round each basket's base, and dims a little toward the stands, while the court itself stays as bright as before.",
	},
	{
		n: 902,
		date: "2026-12-01",
		text: 'Watching a league-mate\'s game in 3D: every quarter is now checked against theirs, not just the first. If their app is a newer version than yours, a "Reload to watch the same game" button shows on the court.',
	},
	{
		n: 901,
		date: "2026-12-01",
		text: "Nightly Recap: each play is now shown exactly as it happened in the game, the same as the live game showed it, instead of a version staged from the play alone. This starts with games simmed from now on. The next game's plays get ready while the one before plays, so there's no extra wait between games.",
	},
	{
		n: 900,
		date: "2026-12-01",
		text: "3D games: the championship and retired number banners in the rafters are now real cloth, each hanging in its own soft folds from a pole on two cables, with the team's titles and retired numbers on them as before.",
	},
	{
		n: 899,
		date: "2026-12-01",
		text: "3D games: long last names on the back of jerseys no longer lose their middle letters under the collar. Every name now sits below the collar and above the number, and the longest ones are arched a little flatter to fit, like real jerseys.",
	},
	{
		n: 898,
		date: "2026-12-01",
		text: "3D games: the rims and nets are now real 3D objects. The net is woven from real cords and knots that hang from loops round the iron, still whip up after a make, shake on a dunk and wrap round the ball as it drops through.",
	},
	{
		n: 897,
		date: "2026-12-01",
		text: "3D games: the Baseline and Corner cameras now stand where real broadcast cameras do. Baseline is down low beside the basket with the play coming right at you, and Corner is up in the lower stands toward the ball's end. There's also a new End camera, up behind the far basket looking down the floor.",
	},
	{
		n: 896,
		date: "2026-12-01",
		text: "3D highlight clips (the play-by-play's plays, the shot chart, Game Recap, the headline play) now show the play exactly as it happened in the game, the same as the live game showed it, instead of a version staged from the play alone. A clip can take a few seconds longer to start the first time. Also, the bench now reacts to the real score after the first quarter.",
	},
	{
		n: 895,
		date: "2026-12-01",
		text: "3D games: the arena is now built all the way round, so a camera on the floor looking back sees the near side's seats, suites and upper deck instead of a dark gap. The light in the stands is sharper too, with pools of light in the suites, shade under each row and real seat shapes, and two rows of courtside seats now run along the near sideline.",
	},
	{
		n: 894,
		date: "2026-12-01",
		text: "3D games: the bench now claps when its team's defense forces a shot-clock or five-second violation, and jumps up for one late in a close game.",
	},
	{
		n: 893,
		date: "2026-12-01",
		text: "3D games: players just out of the game often sit on the bench with a white towel draped round their neck for a few minutes, and take it off to wipe their face with it.",
	},
	{
		n: 892,
		date: "2026-12-01",
		text: "Trading cards: nothing is printed over a player's face any more. On every design the whole head shows, tall hair and long beards included, and the name bar, award label, card number and rookie mark sit under or beside him. The lines pressed into the Chrome and Clean cards now run behind the player instead of across him.",
		cards: true,
	},
	{
		n: 891,
		date: "2026-12-01",
		text: "3D games: you can now move the camera. Under the gear, Camera lets you pick where it stands (Broadcast, High, Courtside, Baseline, Corner or Overhead), then move it higher or lower, further back or closer, around to any side of the floor, and zoom in or out. You can also have it follow one player up close wherever he goes. It's saved on your device and only changes your own view.",
	},
	{
		n: 890,
		date: "2026-12-01",
		text: "3D games: head coaches in suits now show a white shirt and tie in the opening of the jacket, where there was a dark patch before. Coaches in quarter-zips and referees in V-neck shirts show the skin at the collar instead of the inside of the shirt.",
	},
	{
		n: 889,
		date: "2026-12-01",
		text: "3D games: on a big play, teammates sitting next to each other on the bench now jump up together and slap hands up high, turned to each other, palm to palm.",
	},
	{
		n: 888,
		date: "2026-12-01",
		text: "3D games: after a shot, players getting back into the play take the shortest way to where it is going instead of running out to meet it and turning back, and they are on the spot for every pass and loose ball, so the ball no longer jumps a few feet into the hands of the man taking it out. Short passes also stay in the air as long as real ones do instead of being flicked across in a blink.",
	},
	{
		n: 887,
		date: "2026-12-01",
		text: "3D games: when a player sits, his shorts now lie on top of his thighs the way cloth does, instead of standing open at the front with the inside showing.",
	},
	{
		n: 886,
		date: "2026-12-01",
		text: "3D games: no more dent behind a player's shoulder when he raises his arms to shoot, pass or go up for a layup. The skin over his shoulder now stretches smoothly, and his jersey still sits where it should.",
	},
	{
		n: 885,
		date: "2026-12-01",
		text: "3D game: fixed head coaches in suits looking like their whole neck was painted white with the tie running up to the chin. The neck is bare above the shirt collar now, with the tie's knot sitting at the collar and the collar's points beside it.",
	},
	{
		n: 884,
		date: "2026-12-01",
		text: "3D game: a full arm sleeve now goes all the way up under the jersey, with no strip of bare shoulder showing between the jersey and the sleeve.",
	},
	{
		n: 883,
		date: "2026-12-01",
		text: "A game you already have open no longer breaks when an update comes out. The parts that load later, like 3D games and previews, stay available from the version you opened for half a day, and if one is still missing the page reloads itself into the new version.",
	},
	{
		n: 882,
		date: "2026-12-01",
		text: "3D games: the bench now reacts to the moment. Early on a basket gets next to nothing, a three gets a few claps or three fingers held up, and a dunk on somebody, a run or the lead taken late brings men up out of their chairs; in a close finish they are on their feet for everything, and in a blowout the starters go wild for the deep bench. They argue fouls called on them, point at a charge drawn, signal the other team's travels, swat away a block, and men just out of the game take a drink from a squeeze bottle and towel off, both in their team's colors.",
	},
	{
		n: 881,
		date: "2026-12-01",
		text: "Customize Player has an Undershirt pick (Auto, None or Worn, in any color) for the T-shirt under the jersey in the 3D game. Also fixed the gear preview, which showed nothing after today's T-shirt update.",
	},
	{
		n: 880,
		date: "2026-12-01",
		text: "3D games: the ball no longer jumps from one player's hands to another's. Some possessions left it with one player the whole way and then sent it up from a teammate's hands with no pass; every pass is thrown now. Nobody walks with the ball any more either: a player who grabs a rebound or catches it on the move and keeps going puts it on the floor a step later, and picks it up only for his last two steps before he passes or goes up. And after each shot, players getting back into the play run at real NBA speeds and cut across to where the play is going, instead of sprinting faster than anyone in the league to catch up.",
	},
	{
		n: 879,
		date: "2026-12-01",
		text: "3D games: arm sleeves now end in a clean line around the elbow instead of a jagged edge.",
	},
	{
		n: 878,
		date: "2026-12-01",
		text: "3D game: each basket's stanchion now has a round clock standing on its back, the game clock over the shot clock, facing both sidelines like the real ones. It runs live with the game, the same as the clock on top of the backboard.",
	},
	{
		n: 877,
		date: "2026-12-01",
		text: "3D games stay sharp: going to another app or locking your phone during a game no longer made the picture coarser, for that game and for days of games after.",
	},
	{
		n: 876,
		date: "2026-12-01",
		text: "3D games: a player turning to slide sideways, or coming out of a slide, now takes that first step the way he is going by the time his foot lands, so his feet cross under him less often and his knees stay over his toes.",
	},
	{
		n: 875,
		date: "2026-12-01",
		text: "3D games: players whose gear has a T-shirt under the jersey now wear one, made as real cloth in Blender, with its round collar showing in the jersey's neck and its short sleeves over the shoulders. It shows in the Customize Player preview too.",
	},
	{
		n: 874,
		date: "2026-12-01",
		text: "Trading cards now look like real ones. Their card stock, wood, gold and chrome, the gloss on them and every shiny version's foil are rendered in Blender, and each version has its own foil pattern. Open a card and it leans toward your pointer or your finger, and the foil shifts as it moves.",
		cards: true,
	},
	{
		n: 873,
		date: "2026-12-01",
		text: "Customize Player has a Shooting hand pick (Auto, Right or Left). A left-hander shoots, dribbles and finishes with his left in the 3D game, and a sleeve on his shooting arm goes on his left arm. Auto keeps about one player in ten a lefty, the same players every game. Reset to auto and Copy from leave his hand alone.",
	},
	{
		n: 872,
		date: "2026-12-01",
		text: "3D games: players have real hands now, with fingers, knuckles and nails, in place of the old mitten hands. Their fingers wrap the ball when they hold it, spread on it as they shoot and dribble, and make a fist or point when they celebrate. Photographers keep a finger on the shutter, interviewers grip the mic, and finger tape from a player's gear shows on his fingers.",
	},
	{
		n: 871,
		date: "2026-12-01",
		text: "Draft night: if a prospect's father or brothers played in the league, or still do, and are alive, they are at his table as themselves, with their own faces and size (an older father gray and lined). They take the place of the made-up father and brother, and he hugs them when his name is read. A father who has died is not replaced by anyone. The same goes for the room on the Draft page while a team is on the clock.",
	},
	{
		n: 870,
		date: "2026-12-01",
		text: "3D game: players' shoes are now real 3D models, with crossed laces, eyelets, a padded collar, a cupsole with tread and a plain stripe down each side. Low-tops, mids and high-tops each have their own shape, and the old canvas high-tops have a thin flat sole, a rubber toe cap and the stripe around the sole. Real shoe pictures fit whichever cut he wears. Referees' and coaches' trousers rest on the new shoes.",
	},
	{
		n: 869,
		date: "2026-12-01",
		text: "3D games: a defender sliding over to help while he watches the ball now side-steps, the way his feet were already going, instead of walking or jogging sideways with his arms swinging and his legs twisted under him.",
	},
	{
		n: 868,
		date: "2026-12-01",
		text: "3D games: the bench now acts like a real one. Each man sits his own way (leaning on his knees, arms folded, chin in his hand) and now and then two of them turn to talk. On his team's threes, dunks and blocks some jump up with their arms raised, point or pump a fist while the rest clap from their seats; on the other team's big plays a man or two put their hands on their heads.",
	},
	{
		n: 867,
		date: "2026-12-01",
		text: "3D games stay sharp: a slow moment in another 3D picture, like the one on a team's roster page or the draft stage, no longer made your games' picture coarser for days afterward.",
	},
	{
		n: 866,
		date: "2026-12-01",
		text: "3D games: the stands are lit properly. The steps, aisles and trim between the fans used to come out nearly black; now they catch the arena's light like real seating, at the same overall brightness.",
	},
	{
		n: 865,
		date: "2026-12-01",
		text: "3D game: the ball now looks like the one each era played with: a red brown in the fifties with seams of the leather itself, a dull tan brown with black channels through the seventies, a lighter tan in the eighties to 2021, and today's deeper orange. The made-up print's logo is now a round seal. Real-player leagues can also show the real game ball of each season from the Team Info file.",
	},
	{
		n: 864,
		date: "2026-12-01",
		text: "Draft night: in the close-ups at the green room tables and on the stage, a slightly bowed head no longer has its face slid down under the back of its head. Faces now look right from the low cameras.",
	},
	{
		n: 863,
		date: "2026-12-01",
		text: "Team pages: each team's roster now shows what the team is doing today in 3D, in the empty space beside its info - on the team plane, in the locker room, at the shootaround, in the practice gym, in the front office's war room on trade deadline, lottery, draft and free agency days, and at the exit interviews after its season. Old seasons get rooms of their time. Shown where the screen leaves room for it, so nothing on the page moves.",
	},
	{
		n: 862,
		date: "2026-12-01",
		text: "Real-player leagues: the Team Info file now lists the known gear of 16 real players, like Iverson's arm sleeve, Jordan's longer shorts, Stockton's short shorts, Kobe's low-tops from 2008-09 and the tall socks of Michael Cooper and Jason Terry. Load the latest Team Info and Apply Team Info to see it in the 3D game.",
	},
	{
		n: 861,
		date: "2026-12-01",
		text: "3D game: the referees and head coaches now wear real cloth clothes made in Blender, like the players' jerseys: the officials' shirts and trousers, the coaches' suits with lapels, shirt and tie, and team quarter-zips. They change with the season: striped referee shirts before the early seventies, then gray, and today's gray with black sleeves and a red, white and blue collar; dark suits in the sixties, browns and plaids in the seventies, and mostly quarter-zips in recent seasons.",
	},
	{
		n: 860,
		date: "2026-12-01",
		text: "3D games: the suites above the lower bowl are rebuilt. Each is now a warm, lit room behind glass, with lights in the ceiling, a counter and a TV on the back wall and some with a colored wall, and the rooms round the corners are the same size as the rest instead of one long dark room.",
	},
	{
		n: 859,
		date: "2026-12-01",
		text: "Customize Player and Team Gear: the player in the gear preview now wears his team's real 3D jersey from Team Info, as in the game. And Customize Player has a season pick under the preview: he is shown in that season's team, colors and number, with the gear his era wore.",
	},
	{
		n: 858,
		date: "2026-12-01",
		text: "Fixed the error box (\"Identifier 'W' has already been declared\") that stopped 3D pictures and previews from loading. And if the game updates while you have it open, a 3D picture or preview that hasn't loaded yet now reloads the page into the new version instead of showing an error.",
	},
	{
		n: 857,
		date: "2026-12-01",
		text: "3D game: the ball is now built in Blender, with pebbled leather, real channels cut into it and eight panels each a shade apart, lit by the arena's lights with a soft sheen. Its color follows the season: brown before the orange ball came in the late fifties, an orange tan through the seventies, and today's deeper orange brown since the mid eighties.",
	},
	{
		n: 856,
		date: "2026-12-01",
		text: "Customize Player and Team Gear: the player in the preview now wears the same cloth jersey and shorts as in the 3D game, hanging off his shoulders and as long as his era wore them.",
	},
	{
		n: 855,
		date: "2026-12-01",
		text: "3D game: the scoreboard hanging over center court is now a real 3D board made in Blender, with the live score, game clock and the home team's shows on its screens. Each arena has one of five kinds: a cube, a tower, a halo, an oval running right round, or a wide board. You see it in the looks round the building over breaks.",
	},
	{
		n: 854,
		date: "2026-12-01",
		text: "3D game: the photographers along the baselines now hold real cameras with long lenses, black or white. They put them up to their eye when the play comes to their end and rest them on a knee when it goes away. Behind each one is his gear on the floor: a camera bag, a big white lens, a laptop or a second camera.",
	},
	{
		n: 853,
		date: "2026-12-01",
		text: "3D games: the benches and the scorer's table are now built like the rest of the arena. Towels in the team's colors hang over the chair backs and sit stacked at the end of the bench, with squeeze bottles, water bottles and cups round the chairs, drink coolers and cups on a stand, and a bin. At the table the crew have monitors, laptops, keyboards, the scorer's consoles, headsets, papers and their own bottles.",
	},
	{
		n: 852,
		date: "2026-12-01",
		text: "Customize Player: an arm sleeve can now cover just the upper arm, shoulder to elbow.",
	},
	{
		n: 851,
		date: "2026-12-01",
		text: "Customize Player: a knee can now have a padded sleeve, a hinged brace or an old-style knee pad as well as a plain sleeve, and finger tape can go on the fingers you pick, the thumb included, in any color.",
	},
	{
		n: 850,
		date: "2026-12-01",
		text: "3D jerseys: a team's trim round the neck and armholes can now be striped like the real one and set to its real width (Manage Teams, 3D jerseys, Trim width). The game draws it right along the edges of the cloth jersey, so it never sits off the edge.",
	},
	{
		n: 849,
		date: "2026-12-01",
		text: "Customize Player and Team Gear: the player in the preview now stands easy, his weight on one leg and his arms hanging, instead of crouched with his arms held out.",
	},
	{
		n: 848,
		date: "2026-12-01",
		text: "Customize Player: tights can now be full length, three-quarter, to the knee, or compression shorts showing a little under the shorts, and wristbands can be thin, wide or long up the forearm.",
	},
	{
		n: 847,
		date: "2026-12-01",
		text: "3D game: wristbands show on players again. Players coming back from an injury can now wear a calf sleeve, a pad on the elbow, white tape round a finger or two, or a brace on the ankle over the sock, and Customize Player has a row for each so you can put them on anyone, on either side, in any color.",
	},
	{
		n: 846,
		date: "2026-12-01",
		text: "Draft night: a prospect's family at his table now looks like him. His mother, father and brother share his skin tone, his hair color and some of his features, and his parents look their age, with gray in their hair and lines on their faces. The other tables in the room are families too. The same goes for the room on the Draft page while a team is on the clock.",
	},
	{
		n: 845,
		date: "2026-12-01",
		text: "3D game: two players up against each other no longer have their heads drawn into each other. Each stands a little taller, or leans back or away, as far as it takes to keep his head off the other man's, whether that man is in front of him or at his shoulder.",
	},
	{
		n: 844,
		date: "2026-12-01",
		text: "Team Gear: give a whole team stripes round the top of its socks (two or three, in any colors), or none, for its home and road looks. A player's own pick in Customize Player still wins.",
	},
	{
		n: 843,
		date: "2026-12-01",
		text: "Gear: socks in the 3D game now come up as high as players wore them in their era: to under the knee with stripes round the top in the seventies, mid-calf in the eighties, lower in the nineties, and long on some players today. Customize Player has Sock height and Sock stripes to pick them for any player.",
	},
	{
		n: 842,
		date: "2026-12-01",
		text: "3D game: players' jerseys and shorts are now real cloth, made in Blender. They hang loose off the shoulders and hips and fold as the players run, jump and sit, and the shorts are as long and as baggy as each player's era wore them.",
	},
	{
		n: 841,
		date: "2026-12-01",
		text: "Gear: pick a player's shoe cut (low, mid, high or old canvas) in Customize Player. Canvas picked on a modern player turns his shoes into plain white or black canvas ones, and the preview shows the cut.",
	},
	{
		n: 840,
		date: "2026-12-01",
		text: "3D game: players' shoes now come in three cuts. Low-tops sit under the ankle, high-tops (and the old canvas sneakers) come up over it, and the rest are mids, as each player wore them in his era. About half the players today wear low-tops, and high-tops were the shoe of the eighties.",
	},
	{
		n: 839,
		date: "2026-12-01",
		text: "3D game: a ball handler with a defender up on him turns side-on to him, the ball on his far side and his eyes still on his man, instead of standing chest to chest. Pushing the ball up the floor, his other arm is carried bent by his hip instead of swung far back behind him.",
	},
	{
		n: 838,
		date: "2026-12-01",
		text: "Gear: drag the player in the preview to turn him, and tap him to stop or start his turning. A new Feet view shows his shoes up close, and the Legs view keeps both shoes in the picture when he shoots or defends. Each player's page has a Gear button that opens Customize Player at his gear.",
	},
	{
		n: 837,
		date: "2026-12-01",
		text: "3D game: more injuries bring gear with them. A sleeve after a torn biceps or triceps or a broken arm, an undershirt after a rotator cuff or collarbone injury, an ankle brace after peroneal tendinitis, and goggles after a cut eyelid.",
	},
	{
		n: 836,
		date: "2026-12-01",
		text: "3D game: smoother on phones. When the players fill the screen and the phone starts falling behind, the picture gets a bit less sharp within a second or two instead of eight or more, and it stays at a sharpness the phone can keep up with instead of switching back and forth. The players, their reflections and their shadows are also quicker for a phone to draw.",
	},
	{
		n: 835,
		date: "2026-12-01",
		text: "Customize Player: the Gear section can set how long a player's shorts are: Short, Mid-thigh, Above the knee or To the knee. 3D game: in the years when shorts were getting longer or shorter, a few players are ahead of the change and a few behind it, like the long shorts some wore in the late eighties and the short ones a few kept into the nineties.",
	},
	{
		n: 834,
		date: "2026-12-01",
		text: "3D game: dribbling looks more like the real thing. The hand stays on the ball as it pushes it down, the other arm hangs by the thigh instead of being held out in front, a ball handler sets a wide base with a defender in front of him, and he no longer squats into a defender's backpedal when he backs up with the ball.",
	},
	{
		n: 833,
		date: "2026-12-01",
		text: "3D game: knee sleeves come with age. Players past 30 wear one about twice as often as before, young players a little less, and a player who has one keeps it as he gets older.",
	},
	{
		n: 832,
		date: "2026-12-01",
		text: "Gear: the preview in Customize Player and Team Gear can show the player shooting or defending, and Copy from gives him the gear picked for another player. Each roster page has a Gear link to Team Gear, which can now reset its players' own picks. Team gear is kept when a league is exported and imported.",
	},
	{
		n: 831,
		date: "2026-12-01",
		text: "3D game: the players' reflections in the floor are soft now, the way a polished floor shows them, and fade away smoothly up the body instead of stopping at a hard line.",
	},
	{
		n: 830,
		date: "2026-12-01",
		text: "3D game: in seasons before 2002, made-up players mostly play without the headband their face is drawn with, since few players wore one then, and nobody before 1969. Real players keep theirs.",
	},
	{
		n: 829,
		date: "2026-12-01",
		text: "Customize Player: a sleeve, wristband, tights or knee sleeve you pick can stay on Auto color. It then matches the rest of the team's gear, home and road.",
	},
	{
		n: 828,
		date: "2026-12-01",
		text: "Team Gear: each team in Manage Teams has a Team gear button. Pick the color of everybody's sleeves, tights and bands, their socks and their shoes, for the home uniform and for the road one. A player's own picks in Customize Player still win.",
	},
	{
		n: 827,
		date: "2026-12-01",
		text: "3D game: players come back from injuries wearing something for them. A sleeve on the knee after a knee injury, tights down the leg of a pulled hamstring, tape on a sprained wrist, a sleeve over a hurt elbow. More often after long injuries than short ones, for the rest of that season.",
	},
	{
		n: 826,
		date: "2026-12-01",
		text: "3D game: players shade themselves the way a render would. An arm down the side darkens the ribs under it, the shorts shade the legs below the hem, the head shades the neck and shoulders, and it all moves with them. The creases are darker too: under the laces, where the sock goes into the shoe, and inside the hem of the shorts.",
	},
	{
		n: 825,
		date: "2026-12-01",
		text: "Customize Player: a player can have a second pair of shoes for road games. Pick it under Road shoes in the Gear section.",
	},
	{
		n: 824,
		date: "2026-12-01",
		text: "3D game: players' gear follows the season being played. No arm sleeves before 2000-01 and no tights before the mid-2000s, white socks until the nineties, white or black shoes until any color was allowed in 2018-19. Today's players wear what NBA players wear now: tights on nearly half of them, bright shoes on half, and a team's gear all one color. In Customize Player, a pick nobody wore that season says so (\"Not worn in 1985\").",
	},
	{
		n: 823,
		date: "2026-12-01",
		text: "3D game: smoother cuts in condensed games and key plays. Cutting on to the next play no longer freezes the picture for a moment on phones, most of all late in a game.",
	},
	{
		n: 822,
		date: "2026-12-01",
		text: "3D game: a plain turnover no longer looks like a charge. The game's turnovers are never offensive fouls, so no defender falls down drawing one and no official signals one. Those turnovers now show as a travel.",
	},
	{
		n: 821,
		date: "2026-12-01",
		text: "3D game: the picture is sharp now, as fine as your screen with smooth edges instead of blown-up pixel blocks. Players are lit by the arena lights overhead, with skin and shoes catching a little shine, their shadows on the floor are soft, and the dark cartoon outline around them is gone. If a phone can't keep up, the picture steps down a size on its own.",
	},
	{
		n: 820,
		date: "2026-12-01",
		text: "3D game: no more stutter on phones when a game first opens. The new baskets, scorer's table and courtside seats now get ready one piece at a time instead of all in one frame.",
	},
	{
		n: 819,
		date: "2026-12-01",
		text: "3D game: each dribble comes up as high as its rhythm, like NBA handlers: a slower bounce comes up higher, a quick one stays low. The whole dribble also sits lower on the body, at the hip when guarded and around the waist in open floor.",
	},
	{
		n: 818,
		date: "2026-12-01",
		text: "3D game: dribbling looks like NBA dribbling. Guarded, the ball bounces by the hip on the side away from the defender instead of a foot out in front into him, and it only goes out ahead on the move. The dribbling hand hangs below the shoulder instead of coming up level with it, crossovers bounce between the feet, and the ball goes around the shorts instead of through them.",
	},
	{
		n: 817,
		date: "2026-12-01",
		text: "3D game: the courtside seats behind the baskets and in the corners by the table are real 3D chairs now, built in Blender like the bench chairs, with the back row up on a real step. The staff's row behind each bench has chairs in the team's color, and its drinks coolers, cups and the towel piles by the table are 3D too.",
	},
	{
		n: 816,
		date: "2026-12-01",
		text: "3D game: passes off the dribble are timed like NBA passes. A player standing still picks the ball up and holds it a beat before he passes; on the move it goes on his next step or so. Before, every pass came straight out of the dribble.",
	},
	{
		n: 815,
		date: "2026-12-01",
		text: "3D game: the benches are real 3D chairs now, built in Blender off photos of NBA courtside chairs - a padded seat, a padded back rounded at the top with a patch of the team's color, black steel legs crossed under the seat, and a towel over some of them. The players sit in them on the bench.",
	},
	{
		n: 814,
		date: "2026-12-01",
		text: "3D game: dribbling in half-court plays is no longer a metronome. Like a real handler's, each bounce comes a little quicker or slower than the one before, timed from NBA tracking, and a crossover takes a full bounce instead of snapping across.",
	},
	{
		n: 813,
		date: "2026-12-01",
		text: "3D game: the scorer's table is a real 3D model now too, built in Blender off photos of NBA tables - its LED face between a padded black rail and a kick plate, monitors, laptops and water bottles on top, the counter behind it in the home team's color, and a black curtain hung in folds behind it all. The people at the table sit behind it properly from every camera.",
	},
	{
		n: 812,
		date: "2026-12-01",
		text: "3D game: the baskets are real 3D models now, built in Blender off photos of NBA baskets - a padded base and column printed with the team's art, a steel arm out to the board, a lit sign on the boom, clear glass with black padding along the bottom, and the shot clock on top. Players pass in front of and behind them the way they should.",
	},
	{
		n: 811,
		date: "2026-12-01",
		text: "3D game: passes leave the hands at shoulder height like NBA passes, with the arms up into the pass before the ball goes (a pass off the dribble no longer flies from down by the hip), and overhead passes and outlets are let go from up over the head instead of after the arms have come down.",
	},
	{
		n: 810,
		date: "2026-12-01",
		text: "3D game: players wear real sneakers instead of rounded blocks - a shaped sole with toe spring, a rubber outsole that wraps the toe, a padded collar, a tongue, crossed laces and a pull tab. Team colors and real shoe pictures paint each part.",
	},
	{
		n: 809,
		date: "2026-12-01",
		text: '3D Plays "From NBA tracking": a player pulling up for a jumper with the ball comes into his shot at NBA speed and stops hard to go up, instead of drifting in early and standing at his spot holding the ball.',
	},
	{
		n: 808,
		date: "2026-12-01",
		text: '3D Plays "From NBA tracking": teammates keep out of each other\'s way more like NBA players do. They bump into the man with the ball and bunch up about half as often, a pass is caught with room around the catcher, and teammates clear out as a shot goes up instead of crowding the shooter at the rim.',
	},
	{
		n: 807,
		date: "2026-12-01",
		text: "3D game: the dribble with room around the player is back up a little (most of the way to where it was before update 801). Checked on the plays the game actually shows, it now matches NBA tracking at every defender distance.",
	},
	{
		n: 806,
		date: "2026-12-01",
		text: "3D game: a player walking into a jump shot takes a quick last step to set both feet under him before he goes up, instead of jumping with one foot left out wide behind him.",
	},
	{
		n: 805,
		date: "2026-12-01",
		text: '3D Plays "From NBA tracking": a shooter catches the pass where NBA shooters catch it before a jumper, so he less often takes it inside the arc and backs out to shoot a three. Passes are no longer caught out of bounds.',
	},
	{
		n: 804,
		date: "2026-11-30",
		text: "3D game: players dribble at an NBA rhythm. The ball bounces slower when nobody is near the handler and quicker with a defender up on him, instead of one quick beat every time, and it comes up into his hands as he picks it up to pass or shoot. Crossovers are quick and low and go with the way he cuts.",
	},
	{
		n: 803,
		date: "2026-11-30",
		text: "Customize Player has a new Gear section. Pick a player's arm sleeve, wristbands, tights, knee sleeves, socks and shoes for the 3D game, and see him in them, turning, in his team's home or road uniform. Anything left on Auto stays his own, and colors can be his team's, so they change with him when he moves. Anyone in a shared league can set any player's gear.",
	},
	{
		n: 802,
		date: "2026-11-30",
		text: "3D game: a player walking into a jump shot no longer has his back leg snap straight as the shot starts (his back heel comes down over a moment instead), and his toes no longer flick down a few inches at the top of his jump and back up as he lands.",
	},
	{
		n: 801,
		date: "2026-11-30",
		text: "3D game: the dribble no longer comes up so high with room around the player. Wide open it now tops out about waist high, the way NBA tracking has it, and lower the closer the defender. Crossovers on the move no longer pop the ball and the hand up into the next dribble.",
	},
	{
		n: 800,
		date: "2026-11-30",
		text: "Team Schedule now has a season drop-down next to the team, so you can look back at a past season: its game results chart, month calendar and every game with its box score. Seasons whose box scores were deleted (League Settings, Save Old Box Scores) have no games to show.",
	},
	{
		n: 799,
		date: "2026-11-30",
		text: "Draft night: the people at the tables the cameras come close to are now real 3D people instead of flat cut-outs. They sit and chat, turn to the podium and then to the pick, clap when his name is read, and some stand up for him. His own table stands for him. The same goes for the room on the Draft page while a team is on the clock. The smoke by the steps no longer whites out the picture when the camera passes through it.",
	},
	{
		n: 798,
		date: "2026-11-30",
		text: "Apply Team Info (League Settings) no longer re-uploads thousands of old replays in a shared league. Each past season's floor and jerseys are now kept with that season's team records, and replays saved before October show them from there, on every device. A change too big to save for upload in one piece is now saved in pieces instead of failing over and over.",
	},
	{
		n: 797,
		date: "2026-11-30",
		text: "Shared leagues: a very big change (thousands of saved replays at once) is now saved for upload in small pieces, so uploading it no longer re-reads the whole thing for every piece and can't run the device out of memory.",
	},
	{
		n: 796,
		date: "2026-11-30",
		text: "3D game: on the move the dribble hits the floor close in front of the player, where NBA players keep it, instead of out a stride ahead of him. Crossovers on the run come up into the hand that takes them instead of a few inches off it.",
	},
	{
		n: 795,
		date: "2026-11-30",
		text: "Apply Team Info (League Settings) now also covers replays saved before October, which used to show today's floor and jerseys. They get the floor, jerseys and names Team Info has for their own season. Leagues that already pressed it need to press it once more.",
	},
	{
		n: 794,
		date: "2026-11-30",
		text: "3D game, From NBA tracking plays: players attack the basket like NBA players. A man going to the rim with the ball waits for his moment and then goes at it hard, instead of creeping in early and standing under the basket for his layup, and post-ups take their time the same way.",
	},
	{
		n: 793,
		date: "2026-11-30",
		text: "Shared leagues: a change too big to upload in one go (Apply Team Info in a league with lots of saved replays) now uploads in pieces, one after another, instead of failing over and over and keeping the league stuck. Everyone else downloads it in the same pieces.",
	},
	{
		n: 792,
		date: "2026-11-30",
		text: "3D game: dribbling and passing at real heights, measured against NBA tracking. With a defender up on him a player keeps his dribble at his hip, and with room to work it comes up round his waist, instead of the same low pound at his thigh everywhere. Chest passes go out from the chest and are caught there, and the ball goes down under the hand that pushes it instead of running out ahead of it.",
	},
	{
		n: 791,
		date: "2026-11-30",
		text: "Smart CPU's Draft Trades (still off by default): drafts with it on take about half as long. Before each pick the CPU teams now shop only that draft's picks and the players just taken, and each team values the pick on the clock as the player it would take there.",
	},
	{
		n: 790,
		date: "2026-11-30",
		text: "Trading cards no longer show a player's ratings (OVR, POT or the rating boxes) in a league that shows only the tens digit of ratings.",
		cards: true,
	},
	{
		n: 789,
		date: "2026-11-30",
		text: "Draft night (the pick's walk to the stage, and the room on the Draft page while a team is on the clock) is now drawn on the graphics card like 3D games, so it runs smoother on phones. Suits and trousers there hang straight down to the shoes.",
	},
	{
		n: 788,
		date: "2026-11-30",
		text: "Trading cards: every player now has a card for every season he played, drawn by the game in the look of its era (70s-80s, 90s, 2000s-10s, today). The better his season (win shares, against the whole league), the rarer the card: Base, a shiny Silver, numbered Blue /199, Green /99, Orange /25 and Gold /10, and one Black 1/1 for the season's best. His first card is marked RC, and every award he wins, a No. 1 pick, the Hall of Fame and a retired number get cards of their own. Find them on player pages (tap one to see it big, tap again to turn it over) and on the new Trading Cards page in the Players menu, a season's whole set. Global Settings has a Trading Cards switch and a place to load your own card designs.",
		cards: true,
	},
	{
		n: 787,
		date: "2026-11-30",
		text: "College leagues can no longer be started (the mode was never finished). The game no longer comes with its own finals trophy: a league's trophy at center court now comes from Team Info, which can carry a trophy picture beside the teams. Without one, the finals are played on the home floor as it is.",
	},
	{
		n: 786,
		date: "2026-11-30",
		text: "Smart CPU's Draft Trades (still off by default): every trade made during the draft now includes one of that draft's picks, or a player just taken with one. Other trades wait for the summer.",
	},
	{
		n: 785,
		date: "2026-11-30",
		text: "The calendar league setting is now called Real Calendar. It works the same, and leagues that have it on keep it on. Rivals Week is now Rivalry Week. In college leagues, the tournament rounds have plain names (regional semifinals, regional finals, national semifinals), the second tournament is the Invitational, and Bracketology is now Projected Bracket.",
	},
	{
		n: 784,
		date: "2026-11-30",
		text: "Draft night has a new stage, built from photos of the real one: a steel arch over it with lights in its underside, the round's pick board under it filling in name by name as picks are read, tall team panels on either side that show the pick's name once he's called, and green room tables in charcoal cloths with a gold ball on a clear block.",
	},
	{
		n: 783,
		date: "2026-11-30",
		text: "Smart CPU's Draft Trades switch (still off by default) now opens a full trade market as the draft starts and before every pick the sim makes: any CPU team can make any trade, players and picks, not just a deal for the pick on the clock. With it on, a draft takes several minutes longer.",
	},
	{
		n: 782,
		date: "2026-11-30",
		text: "The Season in review button on Season Summary now sits at the bottom of the page.",
	},
	{
		n: 781,
		date: "2026-11-30",
		text: "Player pages no longer have the On The Floor With table (teammates' net per 100 possessions together and apart).",
	},
	{
		n: 780,
		date: "2026-11-30",
		text: "The AI trading cards are gone: the Create Cards page, the card lists on Season History and Draft History, and the Cards section on player pages. A new card system the game draws itself, with packs, is on the way.",
		cards: true,
	},
	{
		n: 779,
		date: "2026-11-30",
		text: "Shared leagues: a game being played live on another device no longer gives its result away before the final. When it's the last game of the Finals or of the regular season, the Ready button, the season's phase, the news, awards, retirements, league history, the bracket, clinch marks and futures bets all stay as they were at tip-off until it ends.",
	},
	{
		n: 778,
		date: "2026-11-30",
		text: "Smart CPU has a new Draft Trades switch under it in League Settings, off by default. Turned on, a CPU team on the clock can trade its pick to another CPU team that would get more from the player it would take there. Every team reads the prospects exactly and they differ only by what they need, so these deals are rare. Leave it off and the draft works as before.",
	},
	{
		n: 777,
		date: "2026-11-30",
		text: "Sportsbook: in the playoffs, the title and conference odds now play out every game left with each team as it will be that night, the same way tonight's game line is set. A team that just lost a key player for the next few games no longer keeps most of him in its title price, and a team down 3-2 can never be a better title or conference bet than the Game 6 it has to win.",
	},
	{
		n: 776,
		date: "2026-11-30",
		text: 'Playoff recaps get player highs right. A "season high" now counts the regular season too, so a player who scored 39 in March no longer gets a "season-high 27" in the Finals; his best of the playoffs is called a playoff high. Counts of 30-point games in the playoffs say "this postseason", shooting marks say "in the playoffs", and recaps no longer count the All-Star Game toward anyone\'s highs, averages or streaks.',
	},
	{
		n: 775,
		date: "2026-11-30",
		text: "3D game, From NBA tracking plays: the man with the ball changes pace like an NBA ball handler. He hesitates, then goes, and cuts sharper to shake his man, instead of gliding along at one speed.",
	},
	{
		n: 774,
		date: "2026-11-30",
		text: "3D game, From NBA tracking plays: players no longer run through each other in the moments after a shot, as they crash the glass, box out or head back down the floor. They go round each other instead.",
	},
	{
		n: 773,
		date: "2026-11-30",
		text: '3D game: the crowd follows the game like a real building. Fans sit through normal play and pop up for each basket of a home run, louder the longer it goes. They rise while a home 3 is in the air during a run, and the whole place stays up and roaring into a timeout called against a run. In a close game they stand for the last minute instead of all of crunch time, and a road basket at the end leaves them standing there, stunned and still. A home win lights up the boards ("HAWKS WIN"), and playoff color-outs look like the real ones: the whole building in one color, a whiteout, or sections in the team color and white.',
	},
	{
		n: 772,
		date: "2026-11-30",
		text: "3D game, From NBA tracking plays: catch-and-shoot jumpers look like the real thing. The pass goes to where the shooter is about to shoot from and he is set as it arrives, instead of catching it on the move and stepping a few feet into his shot.",
	},
	{
		n: 771,
		date: "2026-11-30",
		text: "3D game, From NBA tracking plays: shooters pull up into their jumpers like NBA shooters. They no longer drive past their spot, run back out to the 3-point line and turn around to shoot, or go up still running; they come into the shot under control and are set as they rise. Players also ease into a catch instead of running through it.",
	},
	{
		n: 770,
		date: "2026-11-30",
		text: "3D game: smoother hips. Players' hips no longer jump up or drop for a single frame when they change what they're doing quickly (a backpedal into a jog into a run), when a foot is planted far out to the side, or as they go into a catch, a pass or a shot off the run, where they used to hop up off the floor for a moment.",
	},
	{
		n: 769,
		date: "2026-11-30",
		text: "Apply Team Info in League Settings now covers every season, not just this one. Each season your league has played gets that season's team names, logos and colors, and every saved replay gets that season's floors and jerseys. Replays also keep their custom courts now. Before, pressing the button or changing a court could leave a replay on a plain floor.",
	},
	{
		n: 768,
		date: "2026-11-30",
		text: "Score bugs: overtimes (2OT and up), FINAL/2OT, END 2OT, Elam ending targets, long team names and records, and playoff series lines now fit in every score bug, team and national, instead of running under the clock or off the edge. Like on TV, the words are squeezed a little narrower first and only made smaller if they still don't fit.",
	},
	{
		n: 767,
		date: "2026-11-30",
		text: "3D game: the man with the ball handles it more like a real ball handler. He stays squared up to the rim and his defender while he walks the ball, sizes his man up or backs it out, instead of turning to face every step of his dribble. He also keeps the ball away from his defender and switches hands as he changes direction: crossovers for everyone, between the legs and behind the back only for good ball handlers. Big men keep it simple.",
	},
	{
		n: 766,
		date: "2026-11-30",
		text: "League Settings has a new Apply Team Info button. It puts the Team Info from Global Settings on the league you're in, one time: this season's team names, logos, colors, jerseys, floors and score bugs. A league you've already made otherwise keeps what it was made with.",
	},
	{
		n: 765,
		date: "2026-11-30",
		text: "Live game: the settings menu under the gear is now a list like a video player's. Watch, Speed and Camera zoom each show what they're set to and open their own choices. The 3D speed is in there now, and it's 1x, 1.5x or 2x. There's also a new way to watch under Watch: Condensed. It shows every trip down the floor, misses, turnovers and free throws included, and cuts out the time in between. A game takes about 22 minutes at 1x, 15 at 1.5x and 11 at 2x.",
	},
	{
		n: 764,
		date: "2026-11-30",
		text: "3D game: players' chins no longer disappear behind their necks. Seen from the broadcast camera above, the bottom of a player's face (chin, beard) was hidden behind his own neck and collar, most of all in a defensive stance. The whole face now shows, and a hand or the ball held up in front of it still goes over it.",
	},
	{
		n: 763,
		date: "2026-11-30",
		text: "3D game: shooting off the dribble looks right again. The shooter now picks the ball up as he gathers and takes it up into his layup, jumper or dunk, instead of the ball bouncing on by itself while he goes up empty-handed.",
	},
	{
		n: 762,
		date: "2026-11-30",
		text: "3D game: the floor around the court now matches the court's own edge on every side. A floor that's green along the sideline stays green all the way back to the benches and the stands, instead of turning to a plain brown strip past it, and each side and corner carries its own color out. The floor also darkens slightly at the foot of the stands so it runs into them.",
	},
	{
		n: 761,
		date: "2026-11-30",
		text: "Playoff series page: when the series has a game today, it shows that game's card the same way the Daily Schedule does (line, over/under, each team's best player), with Watch and Sim on it, so you can play it right from the series page. Sim here sits under it when someone else is in charge of simming. Game cards for rebranded teams also show that season's colors now (the 2005 SuperSonics in green, not today's Thunder blue), on the series page and on past nights of the Daily Schedule.",
	},
	{
		n: 760,
		date: "2026-11-30",
		text: "3D game: fewer jerky arms. When a player drops into his defensive stance off a jog, or comes up out of it into a run, the change now eases all the way through instead of jumping the last part in a single frame.",
	},
	{
		n: 759,
		date: "2026-11-30",
		text: "3D game: every game is now played From NBA tracking, on phones and desktop alike - players move, space, cut and screen the way real NBA players did in the tracked games. The 3D Plays choice is gone from Global Settings.",
	},
	{
		n: 758,
		date: "2026-11-30",
		text: "3D game: players' hands look less like mittens up close. The palm is now about as thin as a real one and narrower at the wrist, so hands read as hands in close-ups and replays.",
	},
	{
		n: 757,
		date: "2026-11-30",
		text: "3D game: the interview after the game looks right up close. The sideline reporter now holds her microphone in her fist, up under the player's chin (her open hand used to float past it while the mic pointed back at her), and the player stands easy with one hand making a point at his waist instead of holding both hands up in front of him.",
	},
	{
		n: 756,
		date: "2026-11-30",
		text: "Smart CPU: when deciding whether a hurt player plays through it, CPU teams now weigh each regular-season game by who it's against. A game against the team they're racing for a seed or a playoff spot counts for more than one against a team out of the race, since a win there is also a loss for the rival. Late in the season they update these stakes nearly every night.",
	},
	{
		n: 755,
		date: "2026-11-30",
		text: "3D game, From NBA tracking plays: games on iPhones no longer drop to the flat 2D court. The 3D game now plays with these plays on phones the same as on desktop.",
	},
	{
		n: 754,
		date: "2026-11-30",
		text: "3D game: smoother legs on the run. Leaning into a start or a turn, a player's back leg no longer locks dead straight and then snaps bent a frame later - his back heel comes up off the floor instead, and that foot no longer slides along the floor as he pushes off. A foot leaving the floor also picks up speed over a few frames, not all at once, so knees snap about half as often.",
	},
	{
		n: 753,
		date: "2026-11-30",
		text: "3D game, From NBA tracking plays: teammates now come over and set ball screens for the man with the ball about as often as NBA teams do, most of them early in the possession and just before the shot, and hold them about as long as real screens. Setting up these possessions is also a bit quicker.",
	},
	{
		n: 752,
		date: "2026-11-30",
		text: "3D game: ball handlers pushing the ball up the floor now keep their feet low through each stride like other runners, and a swinging foot's toes no longer dip down through the floor.",
	},
	{
		n: 751,
		date: "2026-11-30",
		text: "3D game: players jogging and running up the floor now keep their feet low through each stride the way NBA players do, instead of kicking their heels up to their knees on every step.",
	},
	{
		n: 750,
		date: "2026-11-30",
		text: "3D game: a new choice under 3D Plays in Global Settings, From NBA tracking (in progress). Every shot's half-court possession is played by players who move the way real NBA players did in 631 tracked games: where they space, when they cut and screen, how defenders shift and react. Nothing is scripted, and the game's result stays the same: the same player takes the same shot from the same spot. Also, a few seconds after a shot, players no longer burst across the floor to catch up to their spots.",
	},
	{
		n: 749,
		date: "2026-11-30",
		text: "3D game: players backpedalling fast, like getting back on defense, now run back tall the way NBA players do instead of staying squatted in a low crouch. Slow backpedals in a defensive stance stay low.",
	},
	{
		n: 748,
		date: "2026-11-30",
		text: "3D game: fixed a glitch where a player now and then snapped round a quarter or half turn in a split second, about once every 13 seconds somewhere on the floor. Players now turn smoothly through those moments.",
	},
	{
		n: 747,
		date: "2026-11-30",
		text: "3D game: fewer leg snaps. On quick steps, like a player turning sharply to run off, his knee and foot no longer jump into place in a frame or two as the leg swings through.",
	},
	{
		n: 746,
		date: "2026-11-30",
		text: "3D game: a player's swinging leg now turns with him when he turns on the run, so his knee no longer knocks in across his other leg as it comes through, and his feet cross less.",
	},
	{
		n: 745,
		date: "2026-11-30",
		text: "3D game: players no longer spin round like turrets. Walking or drifting off the ball, a player keeps facing the ball and turns toward where he is going only as he picks up speed, so he no longer whips round every time he starts or stops. Defenders keep their chest to the ball longer, shuffling and backpedalling the way real ones do.",
	},
	{
		n: 744,
		date: "2026-11-30",
		text: "Smart CPU: CPU teams now decide every night, player by player, who plays through an injury, instead of always using the default setting. A star a week from being back can play while a teammate with fewer days left sits, depending on how much each still helps, the chance of making the injury worse, and what the team is playing for. Contenders push it in the playoffs, and teams with nothing riding on their games rest their hurt players. The Injuries page, roster badges and betting lines follow the calls.",
	},
	{
		n: 743,
		date: "2026-11-30",
		text: "3D game: legs look more natural when players turn. A player's knee no longer knocks in across him as his leg swings through after a turn, his feet stay on their own sides going round tight corners and turning back, and a player backpedalling comes down on his toes without his hips bobbing.",
	},
	{
		n: 742,
		date: "2026-11-30",
		text: "Roster page: an injured player's badge is now yellow when he will play his team's next game, either back by then or playing through under your Play Through Injuries setting (the default for CPU teams). Red means he sits. Move the slider and the badges change with it.",
	},
	{
		n: 741,
		date: "2026-11-30",
		text: "Playoffs on the Real Calendar: when one game of a night is watched live (or simmed by itself) before the others, injured players on the teams still to play that night now keep the days they showed going in. Before, their days were recounted a day or two off, so a player could sit out (or play) against your Play Through Injuries setting even though the roster said otherwise.",
	},
	{
		n: 740,
		date: "2026-11-30",
		text: "3D game: feet and legs hold together better in quick turns. A foot swinging past the other one goes round it instead of through it when a player spins on the spot, and a player who turns to back off steps back on feet pointing the way he faces instead of twisted round behind him.",
	},
	{
		n: 739,
		date: "2026-11-30",
		text: "While a game is being watched live, injured players now show the days they had at tip-off, which is the number the game used to decide who plays through an injury. Before, the roster and other pages already showed the days left after that night, so a player sitting out could look like he was inside your Play Through Injuries setting when he wasn't.",
	},
	{
		n: 738,
		date: "2026-11-30",
		text: "On iPhone, tapping Update and refresh in the installed app now opens the new version the way reopening the app does, so you no longer need to swipe the app closed afterward. The menu bar along the bottom of the live game, box scores and team pages stays at the bottom of the screen instead of floating partway up.",
	},
	{
		n: 737,
		date: "2026-11-30",
		text: "3D game: players' steps look more natural. A walking player always has a foot on the floor (no more little hops), feet come down on a slightly bent knee, a foot no longer taps down and straight back up in quick turns, and arms and legs stay in step going from a walk to a jog. A player who catches on the run keeps his stride, and a shooter's other arm comes down smoothly after the shot.",
	},
	{
		n: 736,
		date: "2026-11-30",
		text: "Playoff series: tap the series tag on any playoff game card (\"Game 3 · Series tied 1-1\") to open that series. On the series page, pick any season and any series from the menus at the top, tap either team's name to go to its page, and switch each team's player table between Per Game, Per 36, Totals, Shot Locations and Feats, Advanced and Game Highs, the same tables Player Stats has.",
	},
	{
		n: 735,
		date: "2026-11-30",
		text: "3D game: leaving the page while a game is still loading no longer makes it load its last quarter again the simpler way when you come back. With 3D Frame Rate on, the Test button now checks each part of the picture in turn, and the copied log says what the camera was on when frames dropped.",
	},
	{
		n: 734,
		date: "2026-11-30",
		text: 'Playoffs on the Real Calendar: the Daily Schedule\'s row of dates now shows every night left in the current round, not just the next one. Tap a later night to see its matchups; games that may not be needed say "If necessary". Game days on team calendars open those nights too.',
	},
	{
		n: 733,
		date: "2026-11-30",
		text: "3D game: players running flat out turn to run the way they are going, watching the ball over their shoulder, instead of running backward at full speed. Feet and knees no longer jump as a foot lands or comes up in quick turns and backpedals.",
	},
	{
		n: 732,
		date: "2026-11-30",
		text: "3D game: the confetti after a title is won at home no longer slows the picture down. With 3D Frame Rate on, a small Test button next to Copy log checks this device's graphics; the result goes into the log.",
	},
	{
		n: 731,
		date: "2026-11-29",
		text: "3D game: a jogging or running player's knee no longer flicks forward the moment each foot leaves the floor; the push-off rolls off the toes smoothly.",
	},
	{
		n: 730,
		date: "2026-11-29",
		text: "3D game: with 3D Frame Rate on, only the frame rate and the Copy log button show over the game. Everything else it measures goes into the copied log.",
	},
	{
		n: 729,
		date: "2026-11-29",
		text: "3D game: leaning into a turn, a player's upper body now goes over with his legs instead of staying upright over hips swung out to the side.",
	},
	{
		n: 728,
		date: "2026-11-29",
		text: "3D game: players lean into their turns and cuts the way runners do, instead of tipping out over the outside foot, and a bump from the side knocks a man away from whoever hit him.",
	},
	{
		n: 727,
		date: "2026-11-29",
		text: "3D game (3D Game Sim set to New): players sit down into their legs when they pull up hard, set off or plant to cut, knees bent and chest out over them, instead of stopping dead at full height.",
	},
	{
		n: 726,
		date: "2026-11-29",
		text: "3D game (3D Game Sim set to New): running players' hips now turn with each stride the way a runner's do, more the harder they run, instead of staying square under them.",
	},
	{
		n: 725,
		date: "2026-11-29",
		text: "3D game: every possession runs its play again on the way to the shot (since update 723 most just handed the ball to the shooter), and jump shots now go up right where the shot chart has them.",
	},
	{
		n: 724,
		date: "2026-11-29",
		text: "3D game (3D Game Sim set to New): players run more like real players. Quicker steps at a jog and a run, hips that rise and fall with each step instead of gliding, knees driven up through the stride, and arms that swing harder the faster a man goes, all measured against NBA game film.",
	},
	{
		n: 723,
		date: "2026-11-29",
		text: "Where every shot is taken from is now decided when the game is simmed and goes up to the league with the rest of the game, before anyone watches. The 3D court shoots from there, every game's shot chart is the same for everyone (even league mates who never watched it), and nothing is uploaded while you watch.",
	},
	{
		n: 722,
		date: "2026-11-29",
		text: "3D game: leaving a game now frees the memory its picture used right away, instead of carrying it into the next game you watch.",
	},
	{
		n: 721,
		date: "2026-11-29",
		text: 'Daily Schedule: playoff games still to be played show where their series stands on the tag at the top of the card, like finished games do: "Game 3 · CLE leads 2-0", "Game 5 · Series tied 2-2", or just "Game 1".',
	},
	{
		n: 720,
		date: "2026-11-29",
		text: "Players: the Face Aging choice reads in full on a phone (All players, Fictional only, Real only). Sons and brothers of players who show up in a draft class now look their age on draft day, like the rest of the class, instead of three or four years younger.",
	},
	{
		n: 719,
		date: "2026-11-29",
		text: "Real Calendar: back to going from one night of games to the next. Dates with no games (Thanksgiving, Christmas Eve, the All-Star break, days off in the playoffs) are skipped again instead of being days of their own, and injuries still go down by every day in between, so the 23rd to the 25th takes two days off.",
	},
	{
		n: 718,
		date: "2026-11-29",
		text: "3D game: watching your own game no longer uploads it to the league again at every quarter. Its shot chart is saved once, when the game is over.",
	},
	{
		n: 717,
		date: "2026-11-29",
		text: "3D game: trips that end in a turnover now play out like any other. The ball is brought up and a play is run, with every defender guarding his man the whole way, and it ends however the game decided: a pass jumped by the man guarding the receiver, the ball poked away, a charge, a travel or a ball thrown out of bounds. With 3D Plays on, most of them are played by it too.",
	},
	{
		n: 716,
		date: "2026-11-29",
		text: "3D game: scores of 100 or more fit the score bug now, a little smaller like TV makes them, instead of filling the box edge to edge or crowding the team's name.",
	},
	{
		n: 715,
		date: "2026-11-29",
		text: "Nightly Recap: games played after the trade deadline get a recap video now. Until this update, every night from the deadline to the playoffs had none, and nights already played stay that way.",
	},
	{
		n: 714,
		date: "2026-11-29",
		text: "3D game: no more stall for a second or so going into a new quarter while the rest of the game is still being set up.",
	},
	{
		n: 713,
		date: "2026-11-29",
		text: "3D game: a team's own floor picture, like the real floors in a real players league, no longer shows up as a plain colored floor. Real players leagues: a team that moves takes its new city's floor, jerseys and score bug and leaves the old city's behind.",
	},
	{
		n: 712,
		date: "2026-11-29",
		text: "3D game: the 3D Movement setting is gone, and with it the lab-captured way of moving. Everyone's 3D game uses its own animations again while a better way of moving is built.",
	},
	{
		n: 711,
		date: "2026-11-29",
		text: "3D Plays (Global Settings, in progress): players catch passes on the move and carry on through the catch instead of stopping dead for it, shooters step into their shots still moving, and the man with the ball works harder at the top, with ball screens set out past the three-point line like real ones.",
	},
	{
		n: 710,
		date: "2026-11-29",
		text: "3D Plays (Global Settings, in progress): on plays where the man with the ball takes his defender on himself, the ball now goes round the floor first when there's time, like real teams do, instead of him holding it at the top.",
	},
	{
		n: 709,
		date: "2026-11-29",
		text: "3D Plays (Global Settings, in progress): players off the ball now make longer moves and now and then cut hard to the rim and back out, instead of shuffling a few steps and standing.",
	},
	{
		n: 708,
		date: "2026-11-29",
		text: "3D Plays (Global Settings, in progress): players now lean into turns and build up speed like real ones instead of snapping from one direction to the next, men off the ball drift on in a curve instead of turning back on themselves, and shooters catch the pass on their way into the shot, so more of each game's shots are played this way.",
	},
	{
		n: 707,
		date: "2026-11-29",
		text: "3D Plays (Global Settings, in progress): defenders off the ball now step in at a drive coming past them and fly back out when it's kicked out, and the driver waits for the help to come before he kicks it.",
	},
	{
		n: 706,
		date: "2026-11-29",
		text: "3D Plays (Global Settings, in progress): drives and cuts to the rim now finish at full speed like real ones, timed into the layup or dunk instead of arriving early and waiting, and more of each game's shots are played this way.",
	},
	{
		n: 705,
		date: "2026-11-29",
		text: "3D Plays (Global Settings, in progress): the man with the ball up top now sizes up his defender like real ones do - a beat on the spot, a shuffle, a hard dribble at the paint and back out - instead of jogging in circles. Passes travel at real speeds (softer when short), and defenders off the ball follow it with their eyes instead of all snapping round at once.",
	},
	{
		n: 704,
		date: "2026-11-29",
		text: "3D Plays (Global Settings, in progress): shooters now come into their shots on the move the way real ones do - stepping into a catch-and-shoot, pulling up off the dribble, finishing at the rim at speed - instead of standing on the spot waiting. Players off the ball stand and relocate more like real ones too, moving with every drive and pass.",
	},
	{
		n: 703,
		date: "2026-11-29",
		text: "3D game, Real movement (Global Settings > 3D Movement): players now run in real captured strides all the way up to a full sprint instead of switching to the old run, defenders helping off the ball stand up ready instead of crouching in a guard's stance, and planted feet hold steadier.",
	},
	{
		n: 702,
		date: "2026-11-29",
		text: "3D game: a first look at a new way of playing the seconds before each shot. Turn on Global Settings > 3D Plays (in progress) and every player reads the floor and decides for himself - the ball swung around, screens set and rolled off, shooters drifting to open spots, help defense shifting and closing out - while every shot and its result stay the game's own. With 3D Movement on Real, players also no longer move in step with each other.",
	},
	{
		n: 701,
		date: "2026-11-29",
		text: "3D game, Real movement (Global Settings > 3D Movement): players moving the real way now keep their eyes on the ball as their shoulders turn, and their arms still do what the play says - a hand on the man they guard, pointing, calling for the ball.",
	},
	{
		n: 700,
		date: "2026-11-29",
		text: "3D game, Real movement (Global Settings > 3D Movement): the man dribbling the ball now moves like a real ball handler too, low in his stance with real footwork, his hand still meeting the ball on every bounce.",
	},
	{
		n: 699,
		date: "2026-11-29",
		text: "3D game: a first look at players moving like real people. Turn on Global Settings > 3D Movement > Real (in progress) and the men walking, jogging and guarding move the way captured people did, steps and all, with their feet staying put where they land. Still being worked on: the man with the ball, catching, passing and shooting look as before.",
	},
	{
		n: 698,
		date: "2026-11-29",
		text: "Real players leagues: the Team Info file in Global Settings > Real Data can now carry the national TV networks and their score bugs for every era. A new real players league gets them automatically, and each new season picks them up again if the file's list has changed.",
	},
	{
		n: 697,
		date: "2026-11-29",
		text: "3D game: everyone now gets the faster drawing on your device's graphics chip and the new arena, so the 3D Drawing and 3D Arena switches are gone from Global Settings. A device that can't draw it that way keeps the old look. To see the frame rate, turn on 3D Frame Rate there.",
	},
	{
		n: 696,
		date: "2026-11-29",
		text: "3D game: no more brief freeze each time the next quarter finishes loading in the background (the shot chart's spots are now worked out along with it). With GPU drawing on, the pregame warm-ups behind the matchup board use it too, so they run smoother.",
	},
	{
		n: 695,
		date: "2026-11-29",
		text: "3D game, Key Plays: the reel starts as soon as the first quarter is ready instead of waiting for the whole game to be worked out, so the wait before the game comes on is much shorter. Each quarter's plays are picked as that quarter comes in, and every quarter still gets its share of the length.",
	},
	{
		n: 694,
		date: "2026-11-29",
		text: "3D game sim: bringing the ball up the floor, the dribbler's teammates now run their lanes wide of him instead of jogging right beside him or brushing past his shoulder.",
	},
	{
		n: 693,
		date: "2026-11-29",
		text: "3D game, GPU drawing (in progress): should run smoother on phones. People who barely move (players sitting on the bench, the scorer's table, photographers kneeling on the baseline, a coach standing with his arms crossed) have their poses worked out every third frame instead of every frame. Anyone who gets up or moves still moves every frame.",
	},
	{
		n: 692,
		date: "2026-11-29",
		text: "3D game sim: a player dribbling at his defender now stays down in his stance and leans into it, with his other arm up in front of him, instead of strolling half upright with that arm flared out.",
	},
	{
		n: 691,
		date: "2026-11-29",
		text: 'Game and night recaps read cleaner. "They" no longer points at the wrong team, the Key stat never repeats what the story already said (and can now be assists, steals or blocks), takeaways make sense on their own, and a night story about a late winner still names the top scorer. A "despite X\'s 28" headline now names the losing team\'s top scorer.',
	},
	{
		n: 690,
		date: "2026-11-29",
		text: "Playoff night recaps are fuller. On a night of four or fewer games every series gets its own paragraph, one- and two-game nights also tell how each game was won, and a new Up next list shows the next games with where each series stands. Title nights give the Finals result and the franchise's title history, and playoff game takeaways give the series instead of the regular-season record.",
	},
	{
		n: 689,
		date: "2026-11-28",
		text: "3D game, GPU drawing (in progress): should run smoother on phones. Each frame's game work (where everyone is, their poses) is now done just after the frame before, while the graphics card is still drawing it, instead of both taking turns.",
	},
	{
		n: 688,
		date: "2026-11-28",
		text: "3D game, GPU drawing (in progress): should run smoother on phones. The baskets, the loose ball, the name tag and the photographers' flashes are drawn by the graphics card itself now, and players' faces are refreshed every few frames instead of every frame, which saves phones a few ms a frame.",
	},
	{
		n: 687,
		date: "2026-11-28",
		text: "3D game, GPU drawing (in progress): should run smoother on phones. Players are drawn with fewer triangles the smaller they are on screen (as few as an eighth of them for the farthest), which looks the same at that size and takes the graphics card about a quarter of the work.",
	},
	{
		n: 686,
		date: "2026-11-28",
		text: "Game notifications show the date without leading zeros: 3/31/25 instead of 03/31/25.",
	},
	{
		n: 685,
		date: "2026-11-28",
		text: "3D game, GPU drawing (in progress): should run smoother on phones. The players were handed to the graphics card a piece at a time, about 2,300 separate steps a frame; all their outlines and shadows now go at once and each player's numbers are sent once, about 800 steps a frame.",
	},
	{
		n: 684,
		date: "2026-11-28",
		text: "3D game, GPU drawing (in progress): the players take much less of the graphics card. Each player's body is now bent into its pose once a frame, instead of once for each of his reflection, his two shadows, his outline and himself.",
	},
	{
		n: 683,
		date: "2026-11-28",
		text: "3D game: no more freezes of most of a second when Key Plays cuts to the next highlight or into a replay. The players' steps were being worked out all the way from the tip at every cut; they now start just before the moment shown.",
	},
	{
		n: 682,
		date: "2026-11-28",
		text: "3D game: uses less of your phone's memory. An old copy of the crowd and the ad boards was being kept all game, and the GPU drawing (in progress) no longer paints crowd pictures it never shows. The GPU drawing also sends its pictures to the graphics card before each frame is drawn instead of partway through.",
	},
	{
		n: 681,
		date: "2026-11-28",
		text: "3D game, GPU drawing (in progress): less is sent to the graphics card each frame, and the page now tries two ways of sending it on your device and keeps the faster one.",
	},
	{
		n: 680,
		date: "2026-11-28",
		text: "3D game, GPU drawing (in progress): faster again on phones. Each player takes less work to get ready, heads are redrawn a few at a time, and the baskets, ball, name tag and heads go to the graphics card together once a frame instead of one by one.",
	},
	{
		n: 679,
		date: "2026-11-28",
		text: "3D game, GPU drawing (in progress): faster on phones with benches and refs on the court. Heads are only redrawn when they change, and far fewer steps go to the graphics card each frame. The frame rate meter now shows the time each part of the picture takes.",
	},
	{
		n: 678,
		date: "2026-11-27",
		text: "3D game, GPU drawing (Global Settings > 3D Drawing > GPU, in progress): the court lines, baskets, ball, scoreboard over center court, scorer's table, courtside seats, benches, refs and photographers are now in, looking the same as in today's drawing. Next: the other 3D scenes.",
	},
	{
		n: 677,
		date: "2026-11-27",
		text: "3D game, GPU drawing (Global Settings > 3D Drawing > GPU, in progress): the players now look the same as in today's drawing, with their own jerseys, numbers, names, faces, hair, shoes and hands, the dark edge around them, and their shadows and reflections on the floor. Court lines, baskets, the scoreboard, benches and refs come next.",
	},
	{
		n: 676,
		date: "2026-11-27",
		text: "CPU teams over the roster limit no longer release a player with years left on a big contract while they could cut a cheaper spare. They first try to trade him away, with a pick attached if that's what it takes, and if nobody takes him they keep him and cut the player they owe least after this season.",
	},
	{
		n: 675,
		date: "2026-11-27",
		text: "Trade rumors: when CPU teams talk trades with each other, the News Feed and the scores ticker now pass it on, from teams calling about a player to offers turned down and deals that came close. Each card's header shows the teams after him and his team, and a player's page lists this season's talk about him below Transactions.",
	},
	{
		n: 674,
		date: "2026-11-27",
		text: 'Shared leagues: when your phone\'s connection drops right as a sim is uploading (switching towers, for example), the app now makes itself a fresh connection and finishes the upload within about half a minute, instead of sitting on "Uploading to the cloud" until you close and reopen it. Sync activity on the Multiplayer Sync page shows real times again instead of "20785d ago".',
	},
	{
		n: 673,
		date: "2026-11-27",
		text: "3D game, New sim: players run like runners now, not like a quick walk. They push off a nearly straight back leg, bend less over the planted foot, and spring up between steps, measured against NBA players running the floor in game film. Ball handlers bringing it up ride higher in their legs too.",
	},
	{
		n: 672,
		date: "2026-11-27",
		text: "3D game: no more freezes of up to a second and a half when Key Plays jumps on to the next play. Each jump now takes a few hundredths of a second, with the same picture as before.",
	},
	{
		n: 671,
		date: "2026-11-27",
		text: "3D game: the score bugs file now has ESPN's looks from its first season (2002-03) on, with ABC's Sundays, playoffs and Finals in ESPN's look from 2006-07, NBC's from 1996-97 to 2001-02, TNT's from 1989-90 to 1998-99, and TNT's playoff series lines. A playoff series line too long for its bug's room is now set smaller to fit. Import the file again to get them.",
	},
	{
		n: 670,
		date: "2026-11-27",
		text: "3D game, a faster way to draw it, to try: Global Settings > 3D Drawing > GPU (in progress) draws the whole game on your device's graphics chip in one picture, in plain kit colors for now, with its frame rate shown over it. Current + frame rate shows today's drawing with the same readout, to compare.",
	},
	{
		n: 669,
		date: "2026-11-27",
		text: "Player Stats: one team in this season now shows only the players on its roster today, like the roster page, so guys traded away or released drop off. The Active roster switch above the table brings them back, and past seasons still show everyone who played for the team that year.",
	},
	{
		n: 668,
		date: "2026-11-27",
		text: "3D game: the score bugs file now also has CBS's late-80s look (1987-88 to 1989-90: Sundays, the playoffs and the Finals) and TBS NBA Thursday's (1989-90 to 1994-95). A team name too long for a bug's room is now set smaller to fit.",
	},
	{
		n: 667,
		date: "2026-11-27",
		text: "Daily Schedule: the trade deadline box is now just a Trade Deadline Day header over that night's games. The Pass deadline button and the extra line are gone; Play > One day passes the deadline as before.",
	},
	{
		n: 666,
		date: "2026-11-27",
		text: "3D game, New sim: drives look like drives. The man with the ball no longer jogs his drive straight at his defender to fill the time before his pass or shot: he sizes his man up where he is, then goes at full speed. And he no longer drifts ahead toward where a drive ends and then crawls, waiting for it to start.",
	},
	{
		n: 665,
		date: "2026-11-27",
		text: "3D game, New sim: the man with the ball no longer walks his dribble straight into the defender in front of him. With a defender in his way he goes by his shoulder at a drive's pace, and a defender being driven at rides the driver on his hip instead of backpedaling square in front of him. Defenders also pick the ball up around half court instead of chasing it back to the far baseline.",
	},
	{
		n: 664,
		date: "2026-11-27",
		text: "Smart CPU: GMs now read the playoffs the way the game plays them. Playoff games are more decisive than regular season ones (starters tire less and lineup fit counts more), so real contenders' title chances go up and long shots' go down. Contenders pay a bit more for upgrades, and teams with little chance keep their picks.",
	},
	{
		n: 663,
		date: "2026-11-27",
		text: "3D game: national TV score bugs can now change with the years. A team looks file can give each network's bug its seasons, so a 2005 game on TNT carries TNT's 2005 bug. The new score bugs file has TNT's looks from 1999-2000 to 2024-25, on its Thursday doubleheaders and in the playoffs, and today's networks from 2025-26 on.",
	},
	{
		n: 662,
		date: "2026-11-27",
		text: 'Smart CPU: the Danger Zone\'s "Run it now" button (Smart CPU moves) now also works during the season, up to the trade deadline. On deadline day, press it after your own moves for one more round of trades between CPU teams.',
	},
	{
		n: 661,
		date: "2026-11-27",
		text: "Smart CPU: CPU teams now make the small trades real teams make most, like a rotation player for a bench player and a second-round pick. In tests they made about twice as many trades with each other by the deadline, spread over twice as many teams.",
	},
	{
		n: 660,
		date: "2026-11-27",
		text: "3D game, New sim: players working their spot off the ball no longer pace back and forth. When the next spot they'd pick is back the way they came, they keep going or pull up and stand a couple of seconds, the way real players spot up.",
	},
	{
		n: 659,
		date: "2026-11-27",
		text: "3D game, New sim: when the defense traps a pick-and-roll, both defenders now jump the ball handler as he comes off the screen and stay on him for a beat. Before, they drifted over late and the trap was hard to see.",
	},
	{
		n: 658,
		date: "2026-11-27",
		text: "3D game, New sim: how the defense plays a pick-and-roll now comes from the players in it. A slow center drops back, players of a size switch, and star ball handlers get trapped now and then. Before, the coverage gave away who was about to take the shot.",
	},
	{
		n: 657,
		date: "2026-11-27",
		text: "Smart CPU: GMs now count how teams have actually played this season, not just their ratings. A team beating the margin its roster and schedule say it should gets credit for the part of that which isn't luck (about a sixth of it by the trade deadline), so its title chances and trade plans move a little with how it plays.",
	},
	{
		n: 656,
		date: "2026-11-27",
		text: "3D game, New sim: players off the ball no longer stop dead on every spot and step straight back to where they came from. They keep walking from one spot into the next, and players running the play's routes carry on into their next run instead of stopping for half a second in between. Far fewer players stand around in a set.",
	},
	{
		n: 655,
		date: "2026-11-27",
		text: "3D game: games start much sooner and no longer crash phones. The game is now worked out a quarter at a time, so it starts as soon as the first quarter is ready, the rest comes in while you watch, and it takes about half the memory it did.",
	},
	{
		n: 654,
		date: "2026-11-27",
		text: "3D game, New sim: rebounders no longer come down and stand still holding the ball. They land still moving, turn up the floor and throw the outlet on the way. Jump shooters drift through the air the way they came into the shot and land a step on, instead of going straight up and down.",
	},
	{
		n: 653,
		date: "2026-11-27",
		text: "3D game: a floor picture can now take in more of the floor around the court, so lettering behind the baselines and along the sidelines shows in full instead of getting cut off. A floor picture made 118 x 66 ft (12 ft past each baseline and 8 past each sideline, 2360 x 1320 at 20 px a foot) is laid down that wide; pictures made on the usual template work as before.",
	},
	{
		n: 652,
		date: "2026-11-27",
		text: "3D game, New sim: players no longer jerk sideways when they get too close to a teammate or an opponent. They see each other coming and bend their run around smoothly, staying on one side instead of swerving one way and then cutting back the other.",
	},
	{
		n: 651,
		date: "2026-11-27",
		text: "Daily Schedule: trade deadline day now reads as one day. Instead of a bare Trade Deadline box and no games, it shows a Trade Deadline Day header on top of that night's games, and picking that date in the week strip shows the same thing. Once you pass the deadline, the games are ready to watch or sim.",
	},
	{
		n: 650,
		date: "2026-11-26",
		text: "3D game, New sim: nobody stands around watching a shot anymore. Players getting back keep jogging back while the ball is in the air, the shooter heads back or a big follows his shot in, and defenders with nobody to box out drift in toward the rebound. Players also no longer freeze for two seconds on every bounce pass.",
	},
	{
		n: 649,
		date: "2026-11-26",
		text: "3D game, New sim: defenders sliding with their man no longer hold both arms straight out like airplane wings. They keep their hands low and active, one down at the ball and the other up in the passing lane, the way real defenders do.",
	},
	{
		n: 648,
		date: "2026-11-26",
		text: "3D game, New sim: the player with the ball stands still less. After catching a pass he eases to a stop over most of a second instead of pulling up in a stride, and on the dribble he keeps working his defender himself: crossing the floor, attacking off the catch and flowing from one move into the next, rather than being walked through the play in short steps with stops in between.",
	},
	{
		n: 647,
		date: "2026-11-25",
		text: "3D game, New sim: players no longer flinch into a defensive crouch. Someone nudged a step aside, slowing for a moment near the ball, or backing off at a walk now stays upright instead of dropping into a slide with arms flung out and popping straight back up, and getting into or out of a stance takes a third of a second instead of a blink.",
	},
	{
		n: 646,
		date: "2026-11-25",
		text: "3D jerseys: the number on the back can sit higher with the name under it, the way Memphis wears it, and names can arch as much as on the real jerseys. Manage Teams, 3D jerseys, Lettering: the back number height, name height and name arch sliders go further.",
	},
	{
		n: 645,
		date: "2026-11-25",
		text: "3D game, New sim: players speed up and slow down more smoothly. A step or two to a new spot eases in and out the way the player actually moved, instead of a burst and a hard stop, and off-ball defenders shift with the ball instead of darting from spot to spot. About a third fewer jerky moments in a game.",
	},
	{
		n: 644,
		date: "2026-11-25",
		text: "Real Calendar: from next season, Rivalry Week has real rivalry games. The league's biggest rivalries (recent playoff matchups, division rivals, nearby cities, good teams), and in shared leagues your teams against each other when they fit, move into that week and get its national TV games. Only dates change: every team keeps the same games, opponents and home games, and no team gets an extra back-to-back.",
	},
	{
		n: 643,
		date: "2026-11-25",
		text: "3D game, Key plays: fixed games where the whole 4th quarter (sometimes the whole second half) played out every possession even when it wasn't close, using up your key plays time so the first three quarters flew by. The time you pick is now also spread evenly over all four quarters, instead of about half of it going to the 4th. A close finish still plays in full on top of that time.",
	},
	{
		n: 642,
		date: "2026-11-25",
		text: "3D jerseys: the chest number can now sit off to one side, like the real Mavericks, Kings and Blazers jerseys, and go much smaller, like the Warriors number inside their logo. Manage Teams, 3D jerseys, Lettering has a new Number left/right slider, and that window now fits on a phone.",
	},
	{
		n: 641,
		date: "2026-11-25",
		text: "Shared leagues with auto play on: the Daily Schedule's game cards now show when auto play sims that day, on your own clock, on a tab at the top of each card like a tip-off time (for example 1:15 – 1:30 PM). Tap any day still to come to see its time on a phone.",
		quiet: true,
	},
	{
		n: 640,
		date: "2026-11-25",
		text: "3D game, New sim: the ball moves around the floor before the play is run, out to a wing, around the arc and back, instead of sitting with the point guard at the top. Players catch it and move it on quickly or take a dribble or two first, and a player who catches it carries on a step instead of stopping dead.",
	},
	{
		n: 639,
		date: "2026-11-25",
		text: "Real Calendar, Play Through Injuries: the betting line, the sportsbook and team strength now judge your hurt players by the days they'll have left on game day, the same way the game decides who plays. A player at 3 days today whose next game is two days away counts as 2 days, so a 2-day setting already includes him. Also, if you never moved the slider with the calendar on, it now always shows the same number of days. Before, it could move a day on its own.",
	},
	{
		n: 638,
		date: "2026-11-25",
		text: "Shared leagues with auto play on: put your mouse over a day still to come on any calendar (the scores bar, the team calendars, the Daily Schedule's days and its month calendar, the date at the top) to see when auto play sims it, on your own clock, like 1:15 – 1:30 PM. On a phone, press and hold the day.",
	},
	{
		n: 637,
		date: "2026-11-25",
		text: 'Real Calendar: injuries now show how many games a player will miss next to his days out, like "9 days (5 games)", counted from his own team\'s schedule. It\'s in the injury tooltip, the Injuries page, his injury history, the game page and the injury news. "12+ games" means more may come (the playoffs, or a series going long). Also fixed: when the game skipped a date with no games, like Christmas Eve, injury days only went down by one. Now every day that passed counts.',
	},
	{
		n: 636,
		date: "2026-11-25",
		text: "3D game, New sim: legs move more like a real body. Toes point out instead of in, so knees stop caving inward, hips turn with the feet, and players step around as they turn instead of twisting on planted feet until their legs cross. A foot no longer gets left behind on its toes, and the stepping leg no longer kicks out to the side.",
	},
	{
		n: 635,
		date: "2026-11-25",
		text: "3D game: the score bug keeps the same proportions on every size of picture, as if the whole picture were shrunk or blown up. The small picture in the Daily Schedule's Nightly Recap no longer has an oversized score bug, and a full size game shows the bug in proportion too. Phones keep their bigger, easier to read bug.",
	},
	{
		n: 634,
		date: "2026-11-25",
		text: "Recaps: every team named in a recap is now a link to its page, not just the teams that played. That covers the night's Streaks, The race and Worth watching on the Daily Schedule, and the Up next part of a game's recap.",
	},
	{
		n: 633,
		date: "2026-11-25",
		text: "Milestone Watch has a new look. Players close to a round number and seasons on a record pace are now clean tables with the numbers in columns. The all-time lists show each active player between the legends he's chasing, with how many he needs to pass the next one. On a phone, tap PTS, REB, AST and the rest to switch lists.",
	},
	{
		n: 632,
		date: "2026-11-25",
		text: "3D game, Cavaliers' score bug: THE DIFF tab now has room for a two-digit lead like +18, instead of cutting it off.",
	},
	{
		n: 631,
		date: "2026-11-25",
		text: 'Daily Schedule: the "Coming up" list of the next night\'s games is gone. To see them, tap that night in the strip of days at the top.',
	},
	{
		n: 630,
		date: "2026-11-25",
		text: "Daily Schedule: finished games that were on national TV now show the network's logo above Final, like the games still to be played and the game's own page.",
	},
	{
		n: 629,
		date: "2026-11-25",
		text: 'Shared leagues: when every team readies up for a regular-season stop like Dec 15, the day no longer sims right away. The ready-up goes away, the auto play countdown comes back, and the day sims when it hits zero. The trade deadline still goes as soon as everyone is ready. Phones also get a push when a ready-up is needed: "Dec 15. Ready up to advance."',
	},
	{
		n: 628,
		date: "2026-11-25",
		text: "3D game, New sim (Global Settings, 3D Game Sim): players no longer skip and drop into a lunge with every step. Feet land where legs can reach, and hips rise and fall smoothly like a real runner's instead of snapping down when a foot touches the floor.",
	},
	{
		n: 627,
		date: "2026-11-25",
		text: "Daily Schedule: on games still to be played, a team's logo, name and record now take you to that team's page.",
	},
	{
		n: 626,
		date: "2026-11-25",
		text: "3D game: the basket's stanchion no longer glitches as the camera moves. The pad on the arm by the backboard stopped blinking in and out, and the post behind the padded column stopped flickering.",
	},
	{
		n: 625,
		date: "2026-11-25",
		text: "3D game score bugs: BONUS no longer covers a team's abbreviation. On the bug the Magic, Spurs, Wolves, Clippers, Grizzlies, Hornets, Pistons, Pacers and Heat share, a team in the bonus now has its end of the bar slide out to make room for the BONUS tag, like on TV. On the Mavericks' bug the scores sit higher, so BONUS under them no longer runs into the numbers.",
	},
	{
		n: 624,
		date: "2026-11-25",
		text: "Finished games: no more green checks in the Line and O/U columns; the side that hit is just in bold.",
	},
	{
		n: 623,
		date: "2026-11-25",
		text: "3D game, New sim (Global Settings, 3D Game Sim): players no longer flicker between standing, a step and a backpedal for a split second. A man creeping an inch at a time now just stands there (still calling for the ball, pointing or with his hands on his hips), and he only backpedals when he is really turned around.",
	},
	{
		n: 622,
		date: "2026-11-25",
		text: "Standings: games back is never negative anymore. Teams are still ranked by winning percentage, like the NBA, so an 18-5 team sits above a 20-6 team. But the 20-6 team is half a game ahead, so it now gets the dash and the 18-5 team shows 0.5 back. Fixed on the Daily Schedule, the Standings page, the dashboard, team pages and the live game's standings.",
	},
	{
		n: 621,
		date: "2026-11-25",
		text: "Month calendars: on a phone you can swipe left or right to go to the next or previous month, with the month sliding along under your finger. The arrows still work too.",
	},
	{
		n: 620,
		date: "2026-11-25",
		text: "Real Calendar: your team's month calendar (dashboard, Schedule, team page) now looks like the scores bar. Each game shows vs or @ and the opponent's logo with the score under it, green for a win and red for a loss, with the national TV network at the top. Home games are no longer filled in your team's color, so they can't be mistaken for wins.",
	},
	{
		n: 619,
		date: "2026-11-25",
		text: "3D game, new arena to try: Global Settings > 3D Arena > New (in progress). The whole building is real 3D, built and lit in Blender: rows, aisles and tunnels, two levels of suites, ribbon boards, the upper deck and the roof. The crowd sits in its seats, stands, waves and claps like before, with empty seats when the gate is small. Off by default while it gets tested on phones. Also, cameras down on the floor no longer see a flat wall of color behind the basket.",
	},
	{
		n: 618,
		date: "2026-11-25",
		text: "3D game: a player with his arms up (dunks, layups, rebounds, blocks, contests, high fives) no longer grows huge wings of jersey from his armpits down his sides. His chest stays its own width with the jersey on it, and his armpit opens up under the raised arm, the way a real body looks reaching up.",
	},
	{
		n: 617,
		date: "2026-11-25",
		text: "Scores bar: a team's name now underlines when you hover or tap it. Tapping the team that lost a played game (or either team in an if-necessary playoff game) now opens that team's roster like it should, instead of the game.",
	},
	{
		n: 616,
		date: "2026-11-25",
		text: "Daily Schedule on phones: each game card now has a player from each team under it, on his team's side. Upcoming games show each team's best player with his points, rebounds and assists a game; finished games show each team's top game score of the night with his points, rebounds and assists in it.",
	},
	{
		n: 615,
		date: "2026-11-25",
		text: "3D game, New sim (Global Settings, 3D Game Sim): a defender running up on a man in his way slows down in time instead of stopping dead on him, keeps up with a man running just ahead of him, and steps aside when someone walks into him instead of being shoved over in a blink.",
	},
	{
		n: 614,
		date: "2026-11-25",
		text: "Links underline again when you hover or tap them: player names everywhere, recap sentences, the ticker, team banners, the league feed and the leaders on Daily Schedule game cards. The date in the top bar is a button now: no underline, just a soft shade on hover and a press when you tap it, and it's no longer cut off at the top and bottom. The yesterday/today arrows at the end of the scores bar no longer go blank on iPhones.",
	},
	{
		n: 613,
		date: "2026-11-25",
		text: "Shared leagues: a game being played live no longer gets stuck as Delayed on everyone else's screen when the person playing it loses their connection. If they get back within a couple of minutes the game carries on; if not, it ends for everyone within a few minutes instead of hanging around. The dot by the date also gets itself back to green when uploads stall, instead of staying red until you refresh.",
	},
	{
		n: 612,
		date: "2026-11-25",
		text: "Daily Schedule: upcoming game cards no longer say Today in the middle, just the line and the over/under. Games on national TV still show the network's logo above them.",
	},
	{
		n: 611,
		date: "2026-11-25",
		text: "Finished games: the line and the over/under are now two columns of the score-by-quarter box, each team's side on its row (+2.5 / -2.5, O 212.5 / U 212.5) with a check on the side that hit. On phones they are two short lines under the box, and the box no longer runs into the team names on narrow phones.",
	},
	{
		n: 610,
		date: "2026-11-25",
		text: "Player pages: All-Time Ranks is now a list like a TV graphic. Pick any stat (every career total, per game numbers and the playoffs, each with his rank on it) to see him with the two players just ahead and the one just behind. Old-time players who only have total rebounds, like Wilt Chamberlain, now count on the rebounding lists here and on Milestone Watch.",
	},
	{
		n: 609,
		date: "2026-11-25",
		text: "3D game: the starting lineups are gone. Before the tip, a matchup board now comes up over the arena while both teams warm up: records and standings, points, points allowed, rebounds, assists, 3PT % and last 10 going in, each team's leading scorer, and the line. It stays up at least 10 seconds, then the game starts from the tip.",
	},
	{
		n: 608,
		date: "2026-11-25",
		text: "Daily Schedule: the month calendar under the date now looks like the strip of days: each day's date with how many games, and your team's little logo in the corner on the days it plays.",
	},
	{
		n: 607,
		date: "2026-11-25",
		text: "Daily Schedule: the upcoming game cards no longer show team overalls in a league with No Visible Team Ratings on.",
	},
	{
		n: 606,
		date: "2026-11-25",
		text: "Daily Schedule: in the strip of days across the top, the days your team plays show its little logo in the corner, instead of the games count in your team's colors.",
	},
	{
		n: 605,
		date: "2026-11-25",
		text: "Daily Schedule: games still to be played get the same cards as played ones, in the teams' colors with each team's record where the score goes, the spread and over/under in the middle, and each team's best player beside it. Watch and Sim sit right on the card, only on games you can sim.",
	},
	{
		n: 604,
		date: "2026-11-25",
		text: "On the Real Calendar, a game in the scores bar turns green when your team won it and red when it lost. Games that were on national TV show the network's logo in the top right corner, and the scores line up now that the arrow by the winner's score is gone.",
	},
	{
		n: 603,
		date: "2026-11-25",
		text: "While a league mate's game is still being played live, no other page gives it away: team records, rank and games back on the roster page, the dashboard and power rankings, team and player stats, league leaders, season highs, injuries picked up in it, head-to-head records and the playoff picture all show how things stood going in, until it's over.",
	},
	{
		n: 602,
		date: "2026-11-25",
		text: "Scores: both teams' records now sit the same way on every game card, under the score on both sides or beside it on both, instead of one jumping up next to a two-digit score.",
	},
	{
		n: 601,
		date: "2026-11-25",
		text: "Player pages: the all-time milestones moved to the bottom as All-Time Ranks, shown for everyone who has played, retired players too: where they stand on the career lists for points, rebounds, assists, steals, blocks and 3-pointers. Tap one to open Player Stats' career totals sorted by that stat, the same as Full list on Milestone Watch.",
	},
	{
		n: 600,
		date: "2026-11-25",
		text: "3D game: with two minutes left in the 4th, a team or network score bug's timeouts drop to the two a team can still use and count down from there as they're called. In overtime it shows each team's two.",
	},
	{
		n: 599,
		date: "2026-11-25",
		text: "On the Real Calendar, the scores bar's games look like a TV score strip: the date and the W or L on top, then both teams on their own rows with logo and score, the winner marked. A game being played live shows the quarter and clock up top, and the next game shows the favorite's spread.",
	},
	{
		n: 598,
		date: "2026-11-25",
		text: "In leagues on the Real Calendar, trades, signings and releases now say the day they happened: on Trade Summary, Transactions, the News Feed, player pages, Free Agents and the best and worst trades. Moves made before this update, and anything in the offseason, still show the season.",
	},
	{
		n: 597,
		date: "2026-11-25",
		text: "3D game, New sim (Global Settings, 3D Game Sim): a defender going for a foul, a steal or a block sets off in time, turning back sooner if he was headed the other way, instead of being yanked onto the spot at the last moment. A loose ball is grabbed on the move instead of with a dead stop.",
	},
	{
		n: 596,
		date: "2026-11-25",
		text: "A finished game's recap opens with its headline and first paragraph on desktop too, like on phones. Read more shows the rest.",
	},
	{
		n: 595,
		date: "2026-11-25",
		text: "A finished game's score banner is laid out more evenly: FINAL sits just over the scores, and the score by quarter with the line and over/under sits just under them. In a window narrower than a full desktop, each team's leaders show under the banner, and the home side is no longer cut off on tablets.",
	},
	{
		n: 594,
		date: "2026-11-25",
		text: "3D game, New sim (Global Settings, 3D Game Sim): threes are left wide open about as often as real ones are as the shot goes up, about one in three, down from about four in ten. More of them now have a defender a step late, closing out.",
	},
	{
		n: 593,
		date: "2026-11-25",
		text: "3D game: the bowl looks like a real NBA arena's. Two rings of suites, lit warm inside, wrap the building above the lower bowl with the ribbon board between them, the score now runs along the middle of the ribbon, and the tunnels into the lower bowl show the lit concourse behind them instead of black holes.",
	},
	{
		n: 592,
		date: "2026-11-25",
		text: "3D game: the baskets look like the NBA's now. The stanchion is padded in the home team's color, with a column up the front leaning back to the boom and a lit sign along the top of it, and the shot clock on the backboard is the league's new round one, with the game clock in amber over the shot clock in red.",
	},
	{
		n: 591,
		date: "2026-11-25",
		text: "3D game: the photographers behind each baseline work from their own boxes, lined on the floor either side of the basket, like at a real NBA game.",
	},
	{
		n: 590,
		date: "2026-11-25",
		text: "3D game, New sim (Global Settings, 3D Game Sim): closeouts look like real ones. The defender is still coming at the shooter as the shot goes up, at a pace drawn from how real defenders close out, and carries on by him after it instead of stopping on his spot and hopping straight up. A defender already on his way flies on through it, and one who was set on his spot starts from a step further off.",
	},
	{
		n: 589,
		date: "2026-11-25",
		text: "3D game: the far sideline is laid out like a real NBA arena. The scorer's table is longer, with courtside seats between it and each bench, and the benches sit further toward the baselines, with black padded chairs and the drinks coolers in the row behind. Coaches pace and huddle in front of their own bench, inside the coaching box.",
	},
	{
		n: 588,
		date: "2026-11-25",
		text: "Season Summary has a Season in review button for every finished season. Tap through the year like a story: the champions, the Finals MVP and MVP, the other awards, the league leaders, your own season and the biggest careers that ended.",
	},
	{
		n: 587,
		date: "2026-11-25",
		text: "Trade Summary now shows a trade tree when something from the deal was traded again: what each team got, what it later turned those players and picks into, and so on, down to where each one ended up.",
	},
	{
		n: 586,
		date: "2026-11-25",
		text: "Smart CPU GMs judge young players more carefully, in the draft and in trades and signings. Lottery picks go more often to the prospects most likely to pan out. The player the draft board ranks first can still fall a long way when his potential is mostly luck.",
	},
	{
		n: 585,
		date: "2026-11-25",
		text: "3D game, New sim (Global Settings, 3D Game Sim): rebounders go up for the ball on the move, still coming as it gets to their hands, instead of getting to the spot and waiting for it to drop to them. How fast each one is going is drawn from how real rebounders move. Also fixed a one-frame hitch when the ball changed hands.",
	},
	{
		n: 584,
		date: "2026-11-25",
		text: "3D game: the scorer's table looks like it does on TV now. Officials and media sit in two rows behind it, the back row up at its own counter in the home team's color, with monitors, laptops, papers and water bottles on the table and a black curtain behind them.",
	},
	{
		n: 583,
		date: "2026-11-25",
		text: "3D game: the NBC and Peacock score bug is about a third bigger on phones, so the records, the clock and the network line are easier to read. It was the smallest score bug on a phone. Desktop is unchanged.",
	},
	{
		n: 582,
		date: "2026-11-25",
		text: "A finished game's score banner now shows the line and the over/under under the score by quarter, with how each went: who covered, and over or under. On phones the game's recap opens with its headline and first paragraph, and Read more shows the rest.",
	},
	{
		n: 581,
		date: "2026-11-25",
		text: "Draft History's Redraft column now shows how far second-round picks rose or fell too, counted from where they went overall.",
	},
	{
		n: 580,
		date: "2026-11-24",
		text: "Fixed the 3D game crashing on iPhones during the starting lineups. Players shown up close are drawn a little coarser now, so they no longer use up the phone's memory.",
	},
	{
		n: 579,
		date: "2026-11-24",
		text: "Draft History's Redraft column now goes by more than career win shares. A player's best five seasons count twice, so stars outrank long careers off the bench, and anyone still playing also gets credit for the seasons he's likely to have left, from his rating and age.",
	},
	{
		n: 578,
		date: "2026-11-24",
		text: "Smart CPU: CPU teams now look for trades with each other twice a week, going into every Sunday and Thursday, and every night for the 10 days before the trade deadline. It used to be about every 10 days. Simming up to the deadline takes a little longer.",
	},
	{
		n: 577,
		date: "2026-11-24",
		text: "3D game, New sim (Global Settings, 3D Game Sim): defenders close out like real ones. The man contesting a jumper is still coming at the shooter as the shot goes up, carries on in the air and comes down going, past him or on to the boards, instead of getting there early and standing still. How open each shot is hasn't changed. Pull-up jumpers off the dribble are taken in stride too, instead of from a dead stop.",
	},
	{
		n: 576,
		date: "2026-11-24",
		text: "Draft History no longer has the Redraft card. The Redraft column stays, and players with no redraft pick now stay at the bottom whichever way you sort it.",
	},
	{
		n: 575,
		date: "2026-11-24",
		text: "Watching a game in 3D, a pregame show plays while the game loads. The lights go down and the building opens with fire, colored lights or a spotlight on the logo, then the starters are called out, each home starter up close as he slaps hands down the line. Cards show the matchup, the starting lineups and the key matchup before the lights come up for the tip. Skip it once the game is ready.",
	},
	{
		n: 574,
		date: "2026-11-24",
		text: "Any two teams have a page of their own: who leads the all-time regular season series, every time they met in the playoffs, the record season by season, their totals side by side and their latest games. Tap a team on a Head-to-Head page, or All-time on a playoff series page.",
	},
	{
		n: 573,
		date: "2026-11-24",
		text: "Draft History redrafts every class that has played at least two seasons, by career win shares: the first round done again, with each pick's team, who it would take now and where that player really went, plus a Redraft column in the table.",
	},
	{
		n: 572,
		date: "2026-11-24",
		text: "Real Calendar: the separate Calendar page is gone, since a team's Schedule page has the same month calendar. The menu and team pages no longer list it, and the dashboard's Full Calendar link and any old Calendar links now open Schedule.",
	},
	{
		n: 571,
		date: "2026-11-24",
		text: "New page, Stats > Milestone Watch: the active players climbing the league's all-time lists in points, rebounds, assists, steals, blocks and 3-pointers and how many it takes to pass the next man up, the ones a few games from a round number like 20,000 points, and anyone on pace for one of the best seasons the league has seen. A player's page shows his part of it.",
	},
	{
		n: 570,
		date: "2026-11-24",
		text: "Game and night recaps repeat themselves less. Their most common lines now come in several wordings. The race only brings up a magic number or a cut line on a night that moved it, so a team moving into or out of a playoff spot is never crowded out, and Worth watching says how far ahead a conference leader is.",
	},
	{
		n: 569,
		date: "2026-11-24",
		text: "The game-by-game strip on Schedule pages is now Game Results: green bars up for wins and red bars down for losses, as tall as the margin, with gray blocks for the games still to play. With the Real Calendar on, every date gets a slot and the games are grouped by month. Hover a bar for the game, tap it for the box score.",
	},
	{
		n: 568,
		date: "2026-11-24",
		text: "The night's recap on the Daily Schedule is built out. Under the headline is a line of the night's other stories, and each game in Around the league says what the result meant: a streak, first place, a clinch, the end of a road trip, who got hurt. New sections follow, each only on a night that has one: By the numbers (like a 20-1 closing run or 12-of-13 shooting), Streaks, The race (clinches, the top of each conference, who moved into or out of the playoff and play-in spots, how close the cut lines are, magic numbers late in the season), Milestones and firsts, Moves (a traded or signed player's first game for his new team, or against his old one) and Worth watching (the next day's best game and why). Game recaps no longer give career totals for players whose earlier seasons came before the league began.",
	},
	{
		n: 567,
		date: "2026-11-24",
		text: "A team's Schedule page opens with its season game by game: a bar for every game, up for a win and down for a loss, as tall as the margin, in the team's color. The longest winning streak is shaded and the playoffs follow a line. Tap a bar for its box score.",
	},
	{
		n: 566,
		date: "2026-11-24",
		text: "Every playoff series has its own page. Tap the games won on the Playoffs bracket, or the series score on a box score: it shows where the series stands, every game with its recap and the games still to come, the series leaders, both teams' stats side by side, their regular season meetings and every other time they met in the playoffs.",
	},
	{
		n: 565,
		date: "2026-11-24",
		text: "3D game, New sim (Global Settings, 3D Game Sim): players catch and throw passes on the move. A man running to a pass no longer pulls up and waits on his spot for it. He catches it in stride and gathers into his shot, his dribble or his next pass, and the man with the ball passes off the dribble instead of stopping first.",
	},
	{
		n: 564,
		date: "2026-11-24",
		text: 'Game recaps know players\' careers and the race now. They call a career high one ("a career-high 34 points"), note a first career triple-double or 30-point game, a rookie\'s debut and where he was drafted, a player\'s first game for a new team or against the team that traded him. They say where a team is on a road trip or homestand ("finished their five-game trip 3-2"), and when a team clinches a playoff spot, the best record, a play-in spot, gets eliminated, or becomes the first team to 50 wins. The Key stat can be offensive rebounds too.',
	},
	{
		n: 563,
		date: "2026-11-24",
		text: 'Game notifications now start the title with the date, like "11/12/25 - Lakers 110 vs. Celtics 86", instead of putting it on its own line under the title.',
	},
	{
		n: 562,
		date: "2026-11-24",
		text: 'Game recaps read like a wire story now. They open with the home city ("DENVER — ") and end with Takeaways (one line on what the game means for each team, like a streak, a season high or where they sit in the standings), the Key moment, the Key stat, and Up next (who each team plays next, with the day of the week when the league uses the Real Calendar). On the Daily Schedule and every box score.',
	},
	{
		n: 561,
		date: "2026-11-24",
		text: "Real Calendar: every date is a day now. A date with no games anywhere, like Thanksgiving, Christmas Eve, the All-Star break or the days between playoff games, no longer gets skipped. One day takes you to it, it's today in the header and on the Daily Schedule, injuries and trade waits count down that day, and teams can make moves. It starts with each league's next season.",
	},
	{
		n: 560,
		date: "2026-11-24",
		text: 'Game recaps tell runs the way broadcasts count them, both numbers and who carried them ("a 31-6 run in the second quarter, 12 of the points from Devin Nash"), say how a close game got away late ("The Knicks were within a point with 4:51 left before the Nuggets closed on a 20-1 run"), and point out when a team went the last five minutes without a field goal. The same goes for the night recap on the Daily Schedule.',
	},
	{
		n: 559,
		date: "2026-11-24",
		text: "3D games: uniforms aren't skin tight anymore. Jerseys hang loose from the chest and shoulders down to the shorts, the way real ones do, instead of clinging to every muscle, and shorts are roomier again.",
	},
	{
		n: 558,
		date: "2026-11-24",
		text: 'Trading Block: while CPU teams think over your offer, the button shows how far along it is, like "Processing 42%", with a bar filling along its bottom edge.',
	},
	{
		n: 557,
		date: "2026-11-24",
		text: "3D games: jerseys fit like real ones. They cover the whole chest out to the shoulders, with proper straps and trim round the armholes, instead of hanging like a loose tank top. Shorts are less baggy, and the short shorts of the 70s and 80s have a clean hem instead of a ragged one.",
	},
	{
		n: 556,
		date: "2026-11-24",
		text: "3D games: players can be drawn on your device's graphics chip, taking work off the game so it runs smoother. Each device checks for itself which way is quicker and uses that. And an arm raised in front of a player's face is now drawn over his head instead of behind it.",
	},
	{
		n: 555,
		date: "2026-11-24",
		text: "Shared leagues: tapping something just as a league mate's change is arriving (a press conference's play button, a signing, a roster move) no longer says \"Still catching up to the cloud\". The press conference plays right away, and anything that changes the league waits a moment for your device to catch up, then goes through.",
	},
	{
		n: 554,
		date: "2026-11-24",
		text: "3D game settings (the gear) are tidier. In a game on the teams' own local broadcasts, you can pick which team's broadcast to watch, and its score bug, right there. The list of play types to put in Key Plays is gone: every kind of big play is always in the reel.",
	},
	{
		n: 553,
		date: "2026-11-24",
		text: "3D games: players' shorts are as long as they were worn in the season being played. Mid-thigh in the 1940s to 60s, short and tight from the 70s through the late 80s, longer through the 90s, baggy down to the knee in the 2000s, and today's length since. Uniform pictures stretch or shrink to fit.",
	},
	{
		n: 552,
		date: "2026-11-24",
		text: "3D games: players' heads sit on their necks instead of looking stuck on the end of a thin stalk, and defenders off the ball keep their hands loose at their sides instead of holding them out in front of them.",
	},
	{
		n: 551,
		date: "2026-11-24",
		text: "3D Key Plays: the reel always shows the last few seconds of the game up to the final horn, even when a team is just dribbling it out, instead of cutting from the last big play straight to the final.",
	},
	{
		n: 550,
		date: "2026-11-24",
		text: "Team schedule: the players' stat lines on upcoming games no longer get cut off when Upcoming and Completed Games sit side by side. The team names make the room instead, and a national TV logo stays at the end of the team names, clear of the players.",
	},
	{
		n: 549,
		date: "2026-11-24",
		text: "When a league mate plays a game live, your header keeps showing the season and the score bar and ticker keep going, instead of \"Live game in progress\". That's only shown to whoever is playing the game or watching it. Leaving a league mate's game you're watching no longer warns that you'll lose the play-by-play; leaving your own live game still does.",
	},
	{
		n: 548,
		date: "2026-11-24",
		text: "3D games: each player's picture takes about a quarter less work to make, pixel for pixel the same, so the background helpers keep up with more of them.",
	},
	{
		n: 547,
		date: "2026-11-24",
		text: "Live games and replays: the buttons over the 3D court (pause, skip, speed, settings) now stay out of the way like the Nightly Recap's, and show when you hover over or tap the court. A new full size button beside them fills the screen with the game.",
	},
	{
		n: 546,
		date: "2026-11-24",
		text: "Score bugs from a team looks file, and the National TV bug, now look the same on a phone as on a big screen. On small screens the scores and other lettering could sit a little high, and thin lines like the ring around a logo came out too thick.",
	},
	{
		n: 545,
		date: "2026-11-24",
		text: "3D games, a step toward a smooth 60 fps: the background helpers that draw the players now hand back each player's picture finished, head and all, so the page itself spends about a tenth of the time it did on them each frame. Players look the same.",
	},
	{
		n: 544,
		date: "2026-11-24",
		text: "3D games: an and-one on a shot from way out at the buzzer now shows the foul. The man who fouled him is right on him as he lets it go, swiping at his arm, instead of nowhere near him.",
	},
	{
		n: 543,
		date: "2026-11-24",
		text: "Shared leagues: when the auto-play scheduler or a league mate sims a day, your screen now keeps up without a reload. The date at the top, the Play menu, today on the scores bar, the ticker's next games, the calendar on a team's page and the Auto Play schedule all move to the new day.",
	},
	{
		n: 542,
		date: "2026-11-24",
		text: 'No more "Watch live?" popup when a league mate starts a live game. It shows up in the header\'s live scores like any other, and you tap it there to watch.',
	},
	{
		n: 541,
		date: "2026-11-24",
		text: "Daily Schedule: the Nightly Recap video now sits at the top of the right-hand column, above Top Performers, so the night's story and the scores move up. On a phone it's still first in the Recap tab.",
	},
	{
		n: 540,
		date: "2026-11-24",
		text: 'Real Calendar: the month calendar no longer labels back-to-backs with "B2B".',
	},
	{
		n: 539,
		date: "2026-11-24",
		text: "The rest of BBGM's latest updates: releasing a player now gives you an Undo button, exhibition games can heal injuries first, Back from Customize Settings keeps what you entered for a new league, the graph pages remember your picks, and God Mode's Danger Zone can randomize every contract. Starting and stopping sims is also more reliable.",
	},
	{
		n: 538,
		date: "2026-11-24",
		text: "Daily Schedule: a national TV game's network logo now sits in the same spot on every upcoming game, at the end of the team names next to Watch/Sim, instead of floating mid-card or running into the buttons.",
	},
	{
		n: 537,
		date: "2026-11-24",
		text: "National TV: a game you watch live is on the same network the Daily Schedule showed for it. Watching your game before the rest of its night was played could put it on national TV by mistake.",
	},
	{
		n: 536,
		date: "2026-11-24",
		text: "Sportsbook: preseason win totals are no longer too far apart. Before the schedule comes out, the best teams' lines ran up to 3 wins too high and the worst teams' up to 3 too low, so a favourite's over hardly ever hit. They now match the lines opening night shows.",
	},
	{
		n: 535,
		date: "2026-11-24",
		text: "Box score banner (refreshed look): the city name now links to the team page like the logo and team name. A game that was on national TV shows the network's logo next to FINAL.",
	},
	{
		n: 534,
		date: "2026-11-24",
		text: "Real Calendar: the scores bar starts on opening night, even when your team was off that night.",
	},
	{
		n: 533,
		date: "2026-11-24",
		text: "3D game: the court floor is drawn at twice the detail, so wood planks, paint and floor pictures look sharper. Real players leagues: Real Team Info (Global Settings) can now also set each team's 3D jerseys, court and score bug season by season, put on automatically each new season.",
	},
	{
		n: 532,
		date: "2026-11-24",
		text: "Team colors show again in shared leagues. Opening a league while it was still reconnecting left them off for the whole visit, so home games on the scores bar were black. The scores bar's days and arrows also line up now, with no stray line under them.",
	},
	{
		n: 531,
		date: "2026-11-24",
		text: "National TV score bug: the scores, team names, clock and records now sit right in the middle of their bars.",
	},
	{
		n: 530,
		date: "2026-11-24",
		text: "Fixes from BBGM: dropdown menus are readable again in dark mode on the newest Chrome, pausing and playing a live game can no longer count its result twice in the standings, the top bar shows your next game right after the trade deadline, and undoing a trade gives players back their playing time settings.",
	},
	{
		n: 529,
		date: "2026-11-24",
		text: "3D game: smoother on most phones and computers. The players' new poses are drawn in the background again instead of holding up each frame, which devices with a graphics card had been doing for every player.",
	},
	{
		n: 528,
		date: "2026-11-24",
		text: "3D Game Sim (Global Settings): players look more natural. Defenders away from the ball stand and walk upright instead of crouching in a stance, and the man guarding the ball sits in a lighter stance. Running and walking strides fit the players' legs now, so no more wide, spidery splits.",
	},
	{
		n: 527,
		date: "2026-11-24",
		text: "Real Calendar: the scores bar at the top no longer gets its bottom row cut off when a scrollbar shows.",
	},
	{
		n: 526,
		date: "2026-11-24",
		text: "Real Calendar: on a team's calendar, every day now opens that day's Daily Schedule, not just the days the team plays.",
	},
	{
		n: 525,
		date: "2026-11-24",
		text: "Player names no longer underline when you hover them, anywhere: tables, Daily Schedule game cards, top performers, the news feed and recaps (a recap sentence gets a faint shade instead). A player's face now opens the player page too, wherever it sits next to the name.",
	},
	{
		n: 524,
		date: "2026-11-24",
		text: "Daily Schedule on a phone: the Scores tab now comes first, before Recap and Standings. Live game: the line, total and season series above the court no longer run over the team names. When they don't fit beside the names, they drop to a line underneath.",
	},
	{
		n: 523,
		date: "2026-11-24",
		text: "Real Calendar: the defending champion now always opens the season at home on opening night. To fit it in, a couple of nearby games can trade nights, and nobody ends up with a tougher stretch than before.",
	},
	{
		n: 522,
		date: "2026-11-24",
		text: "Real Calendar: checked across dozens of generated seasons. Opening night and Christmas matchups no longer add any three-in-threes, cross-country back-to-backs or extra travel to anyone's schedule, and the defending champion now hosts opening night far more often.",
	},
	{
		n: 521,
		date: "2026-11-24",
		text: "Team page (refreshed look), Schedule section: on the Real Calendar it's now the team's month calendar, each game on its date, instead of numbered games.",
	},
	{
		n: 520,
		date: "2026-11-24",
		text: "Real Calendar: the Play Through Injuries sliders now go a day at a time (1 day, 2 days, 3 days...). Performance is prorated by days left, so a player plays exactly as well as he would with the same time left in a league off the calendar.",
	},
	{
		n: 519,
		date: "2026-11-24",
		text: "Real Calendar: national TV now follows the NBA's real TV schedule. Tuesdays and Wednesdays are doubleheaders, Thursdays get games from mid-January, Fridays double up from January, and weekend games start in January and February. Every game on opening night and Christmas is national, MLK Day has four, and Rivalry Week (the week after MLK Day) features division rivals. Starting next season, the champion hosts opening night, and the biggest matchups land on opening night and Christmas. The calendar marks all these nights.",
	},
	{
		n: 518,
		date: "2026-11-24",
		text: "Real Calendar month view: the arrows now sit on either side of the month, and the month itself is a menu to jump to any month of the season.",
	},
	{
		n: 517,
		date: "2026-11-24",
		text: "3D game, New sim (Global Settings, 3D Game Sim): the man with the ball no longer stands on his spot. On the dribble he works his defender, going side to side, attacking him a few dribbles and backing out, giving ground when crowded and sizing him up, all within a few steps of where the play has him. Once he picks it up, his feet stay put: no walking with the ball.",
	},
	{
		n: 516,
		date: "2026-11-24",
		text: "Real Calendar scores bar and month calendar: tap a game's team logo or abbreviation to open that team's roster (the rest of the box still opens the game). In the scores bar, off days are now slim columns, and scores no longer get cut off on phones.",
	},
	{
		n: 515,
		date: "2026-11-24",
		text: "Nightly Recap is now just the night's games, one after another (no Player of the Night, top plays or standings after them). A night's recap also waits until the whole day is over: simming one or a few of a day's games no longer brings it up.",
	},
	{
		n: 514,
		date: "2026-11-24",
		text: "Daily Schedule's row of days: each day shows how many games it has, on your team's color when your team plays.",
	},
	{
		n: 513,
		date: "2026-11-24",
		text: "Real Calendar scores bar: hovering or tapping a day keeps its color and no longer underlines everything, it just lights up a little.",
	},
	{
		n: 512,
		date: "2026-11-24",
		text: 'Shared leagues: no more "Reconnecting to the shared league" pop-up. While your device reconnects, the header still shows it.',
	},
	{
		n: 511,
		date: "2026-11-24",
		text: "3D game, New sim (Global Settings, 3D Game Sim): players off the ball no longer stand on their spots waiting for the play. Each works his spot, walking it and jogging to a new one, gets out of the way of a drive or slides to where the kick-out would find him, and after a pass cuts to the rim or relocates instead of standing to watch.",
	},
	{
		n: 510,
		date: "2026-11-24",
		text: "Sportsbook, checked against hundreds of simulated seasons and fixed where it missed: spreads price the margins games really end on (some now come at -120 or +100), opening-night and playoff totals are no longer 6 points off, futures and award odds are sharper (the MVP and rookie-of-the-year leaders were priced far too long), and a bet on a game still being shown live stays open until it ends there.",
	},
	{
		n: 509,
		date: "2026-11-24",
		text: 'Shared leagues: the "Reconnecting to the shared league" warning shows once and fades, instead of stacking up several at a time.',
	},
	{
		n: 508,
		date: "2026-11-24",
		text: "Real Calendar leagues: Pause Sim On Days has one-tap Dec 15, Jan 15 and Trade deadline, and a month and day picker for any other date.",
	},
	{
		n: 507,
		date: "2026-11-24",
		text: "Shared leagues: when your device isn't in charge of simming and you try something only that device can do, it now tells you who is, instead of doing nothing. The Danger Zone's Smart CPU button also offers Sim here, and in the preseason it now runs a last round of free-agent signings before the trades.",
	},
	{
		n: 506,
		date: "2026-11-24",
		text: "Real Calendar leagues: Pause Sim On Days now takes dates, like Dec 15. Each one pauses the sim every season, before the first night with games on or after it.",
	},
	{
		n: 505,
		date: "2026-11-24",
		text: 'Player pages now show, in small print under the contract, when a recently signed player can be traded, like "Tradable Dec 15".',
	},
	{
		n: 504,
		date: "2026-11-24",
		text: "Real Calendar leagues: every re-signed player can't be traded until January 15, this summer's included. Free agents signed in the summer still open up December 15.",
	},
	{
		n: 503,
		date: "2026-11-24",
		text: "Real Calendar: the trade deadline now falls when the NBA's does, on the Thursday about 10 days before the All-Star Game (early February). It starts with next season's schedule. A league with its own Trade Deadline setting keeps it.",
	},
	{
		n: 502,
		date: "2026-11-24",
		text: "Smart CPU GMs: a CPU team now passes on a trade if a clearly better one will open up once recently signed players can be traded. CPU teams also never trade a player they just signed, even with God Mode on.",
	},
	{
		n: 501,
		date: "2026-11-24",
		text: "Real Calendar leagues: a player who signs now can't be traded until the NBA's real dates. That's December 15 for summer signings (it was 14 games, around mid-November), January 15 for every re-signing, and three months after signing for anyone signed in the preseason or during the season. This summer's signings move to those dates when the season starts. Classic leagues keep 14 games.",
	},
	{
		n: 500,
		date: "2026-11-24",
		text: "Smart CPU: the Danger Zone (God Mode) has a button that runs the CPU teams' trade market now, while re-signing players or in the preseason. It's for a league that turned Smart CPU on after that market would have met. Only the person in charge of simming can run it.",
	},
	{
		n: 499,
		date: "2026-11-24",
		text: "3D game, New sim: players' feet stay planted through shots, jumps, screens and jab steps too. A shooter steps into his shot and leaves the floor from where his feet are, comes down on the feet his jump puts down, and a jab step is a real step out and back.",
	},
	{
		n: 498,
		date: "2026-11-23",
		text: "Nightly Recap: smoother into each game. The GAME RECAP card no longer stutters as it comes up; the 3D court is set up behind it once it's still, and the arena is painted once instead of twice.",
	},
	{
		n: 497,
		date: "2026-11-23",
		text: "Real Calendar month view: home games are a plain fill in your team's color (no stripe on top), and the small calendar on the dashboard now shows each game's score.",
	},
	{
		n: 496,
		date: "2026-11-23",
		text: "Daily Schedule's row of days (Real Calendar): swipe it to move a week at a time, or use the arrows on a computer. The night you're looking at is filled in, and tonight has a red dot.",
	},
	{
		n: 495,
		date: "2026-11-23",
		text: "Real Calendar month view, redesigned (Schedule, Calendar, dashboard): every night is a tile, home games filled in your team's colors, road games a plain card, each with the opponent's logo, the result and the score. National TV games still to come show the network, and the months are tabs with your record in each.",
	},
	{
		n: 494,
		date: "2026-11-23",
		text: "Real Calendar scores bar: it now works like the regular one. It opens on its right end with your next game, runs through that game instead of the days after it, and has the same yesterday and today buttons on the right, which stay put while you scroll back.",
	},
	{
		n: 493,
		date: "2026-11-23",
		text: "3D game, New sim (Global Settings, 3D Game Sim): players' feet now plant on the floor and stay put instead of sliding. Pulling up takes braking steps out in front, a hard cut plants the outside foot, and defenders slide with their feet apart instead of skating.",
	},
	{
		n: 492,
		date: "2026-11-23",
		text: 'Real Calendar: injuries count in days. Players show "Out 19 days" (roster, Injuries page, box scores, news, injury history), going down by one every day, off days included, and they still miss as many games as they would without the calendar. Play Through Injuries and the wait before a newly signed player can be traded are in days too.',
	},
	{
		n: 491,
		date: "2026-11-23",
		text: 'Live games: the top of the page now shows the matchup instead of "Live Game Simulation": both teams with their records coming into the game (their seeds in the playoffs), the spread, the over/under from the sportsbook, and the season series or the playoff series. A game on national TV shows the network\'s logo. The Replay label is gone.',
	},
	{
		n: 490,
		date: "2026-11-23",
		text: "Smart CPU GMs, trading with people: on top of the trade difficulty, a CPU team now also turns down any trade it would lose by its own read, wherever it sits in the standings. Before, only contenders and rebuilding teams said no, so a team in the middle could still give a good player away for less. What would make this work, the trading block and trade proposals now come back with deals the team would actually take. On an easy trade difficulty nothing changes.",
	},
	{
		n: 489,
		date: "2026-11-23",
		text: "Press conferences: when a team trades for or signs a player with 50+ potential, it now holds a 3D press conference for him. He stands in front of the team's backdrop in his own clothes holding up his new jersey (name and number on the back), with the GM and coach (sometimes the owner) beside him and photographers flashing, then they talk at a table or a podium. Each one is different and plays the same every time. Watch it with the play button on the trade page, in the news feed, and in player and team transactions.",
	},
	{
		n: 488,
		date: "2026-11-23",
		text: "League hub fixes: on the live site the home team's side of each score card now mirrors the away side like it should, and the phone tabs keep their order. In the playoffs, the series (Game 7, DAL wins 4-3) hangs on a small tag at the top of the card, and Final with the line sits below it. The week strip's days no longer underline when tapped.",
	},
	{
		n: 487,
		date: "2026-11-23",
		text: "Nightly Recap: the newest night's recap now leads the League Headlines on the new dashboard and starts playing on its own once you scroll to it. Tap it to watch it full size (turn your phone sideways for the biggest picture). Every recap now has a full size button too.",
	},
	{
		n: 486,
		date: "2026-11-23",
		text: "Nightly Recap: after the games now come the Player of the Night (his best plays, with his name and line along the bottom; Full and Medium), the night's top plays counted down from 10 (5 on Medium, 3 on Short), each under its own game's score bug, and the standings through that night, each conference split into the playoff spots, the play-in and the rest.",
	},
	{
		n: 485,
		date: "2026-11-23",
		text: "Live games, more safety checks: while the last game of the Finals is being played live, nobody can move on to the draft until its final. A live game left behind by a page that closed without saying so can no longer hold up the playoffs. While you're playing your own game live, the other live scores in the header can't be tapped, since leaving your game would end it for everyone. And the standings on Daily Schedule no longer count a game still being played.",
	},
	{
		n: 484,
		date: "2026-11-23",
		text: "Real Calendar leagues: the date in the header is now a calendar page with the weekday on it (WED 12 NOV), next to the season and phase (2025-26, Regular season). Tap the calendar for the Daily Schedule, or the words for your roster (the bracket in the playoffs). In the scores bar, home games are filled in your team's color instead of black, and a game still to come is centered in its box.",
	},
	{
		n: 483,
		date: "2026-11-23",
		text: "Nightly Recap: smarter picks of each game's plays, for games played from this update on. A close game's recap is built around the plays that swung it most at the end, and a blowout's around the best plays from while it was still a game, never garbage time. Dunks now count over layups, the offense comes first (a block now and then, a steal only when it turned the game), and no one player fills the whole recap. One play a game is the game-winner if there was one, else the shot that swung a tight finish most, else the MVP's best play.",
	},
	{
		n: 482,
		date: "2026-11-23",
		text: "Score bugs: a league with no national networks from a team looks file now gets our own National TV, with its logo on the national games' previews and its own score bug in the 3D game. Team score bugs in the 3D game now show all seven timeouts the way TV does. Loading a team looks file on one team's score bug or court page now tells you to import it in Manage Teams instead.",
	},
	{
		n: 481,
		date: "2026-11-23",
		text: "Daily Schedule is now a league hub, like ESPN's or NBA.com's. A week strip runs across the top. The night's recap leads with the league's biggest stories, under the Nightly Recap video. Each final is a card in both teams' colors, with the records, the pregame line, the recap and each team's two best players. Beside it are top performers, standings, injuries and the next night's games with records and lines. On a phone, it's in Recap, Scores and Standings tabs.",
	},
	{
		n: 480,
		date: "2026-11-23",
		text: "Live games: the League Hub's scores, your team's results and news, the Nightly Recap video and player game logs now also wait for a live game's final. If the screen playing a game goes quiet (phone locked, app closed), the header says Delayed, and after 3 minutes the game is final for everyone and stays final even if they pick it back up.",
	},
	{
		n: 479,
		date: "2026-11-23",
		text: "Real Calendar leagues: the League Feed, profiles and quoted posts now show the date (Tue, Nov 11) instead of a day number, and so do the sim's pause stops: the ready-up says Play Jan 15 and auto play says it stopped after Jan 15.",
	},
	{
		n: 478,
		date: "2026-11-23",
		text: "Smart CPU GMs: a CPU team now signs a new free agent only when it is clearly better off with him, the same rule it already uses for trades. Bad teams no longer hand big multi-year deals to low-rated players (like $19.7M a year to a 49) and keep their cap room open instead. Good free agents still sign.",
	},
	{
		n: 477,
		date: "2026-11-23",
		text: "Live games in the header now look like a real scoreboard: each game shows both teams with their logos and scores, and the quarter and clock (Half, End Q3 or Paused on a break). Tap a game to watch it.",
	},
	{
		n: 476,
		date: "2026-11-23",
		text: "3D game: the board over center court is now a real jumbotron. It has video screens on all four sides, a ring round the top with both teams, the score, the period and the clock, and a lower ring that runs with the ribbon boards. Each arena has its own shape: a cube with cut corners, a big halo over the screens, or a long curved board. Over breaks the screens show the score, the home team's logo, crowd prompts and the sponsors.",
	},
	{
		n: 475,
		date: "2026-11-23",
		text: "Phone notifications now say which day they're about: the first line under the headline is the date (Wed, Nov 12), or Nov 14–20 for a week. Leagues without the Real Calendar show the day number (Day 34).",
	},
	{
		n: 474,
		date: "2026-11-23",
		text: "Real Calendar leagues: the scores bar is now your team's calendar in one row. Every day has a box, off days too, with its weekday and date on top (SAT 11/15). A game day shows the opponent (@ on the road) and a green W or red L with the score, home days are filled black like on the team calendar, and today is outlined in red. Arrows page through it on a computer, and All scores at the end opens the Daily Schedule.",
	},
	{
		n: 473,
		date: "2026-11-23",
		text: "3D game, New sim (Global Settings, 3D Game Sim): after a miss or a turnover, defenders now run back and pick up their man on the way, the way NBA defenses do, instead of all dropping into the paint. On a fast break the engine scored, the play still has them beaten.",
	},
	{
		n: 472,
		date: "2026-11-23",
		text: "Draft night: players now take hearing their name like the real thing. Some smile, nod and button their jacket, some bury their face in their hands or wipe away tears, some throw their arms up, pump a fist and shout, point to the sky or put a hand on their heart, and some just sit there stunned. There are 13 ways to take it in the chair and 16 on their feet, each player always takes it the same way, and the happy ones grin through the hugs. On stage they wave, point, raise a fist, clap or bow with their hands together instead of dropping into a game stance.",
	},
	{
		n: 471,
		date: "2026-11-23",
		text: "3D game, New sim (Global Settings, 3D Game Sim): defenders now guard their own man between plays. On the ball they sit about a step and a half off, tighter on a shooter and looser on a quick driver; off the ball they sag toward the rim and over to the ball's side the way NBA defenders do, more off a man who can't shoot. When a man drives, the nearest defender away from the ball steps up into his way.",
	},
	{
		n: 470,
		date: "2026-11-23",
		text: "Nightly Recap: a new look. Its titles and cards are set in a tall broadcast typeface, the opening title stands on one line over a lit arena floor, and the Game Recap, Final and 2nd Half graphics are flatter and sharper.",
	},
	{
		n: 469,
		date: "2026-11-23",
		text: "National games: the box on the Daily Schedule and the team schedule now shows the network's logo in its own colors next to the teams, instead of the black tab (the scores bar and the dashboard too). National score bugs show the game's real night with the Real Calendar on, and leave the night out with it off.",
	},
	{
		n: 468,
		date: "2026-11-23",
		text: "Nightly Recap: it now opens with a Nightly Recap title, and a 2nd Half graphic (or Overtime) plays between the halves. The controls are on the video itself, like the 3D game's, and the plays can run at 2x (the graphics stay at normal speed). The Final card shows each player's head and shoulders instead of a cut-off face.",
	},
	{
		n: 467,
		date: "2026-11-23",
		text: "Nightly Recap: the Daily Schedule now has a recap video of the night, for games played from this update on. Each game gets a Game Recap card, its biggest plays on the 3D court, and a Final card with the score and three players a side. Pick how long it runs (Full, Medium, Short or One play a game). The shortest still shows each game's biggest play: the game-winner if there was one, otherwise the best play of the game's top player. The last 7 nights can be watched.",
	},
	{
		n: 466,
		date: "2026-11-23",
		text: 'Real Calendar leagues: the playoffs now run on the NBA\'s real schedule. The play-in is Tuesday, Wednesday and Friday, round 1 opens with four series on Saturday and four on Sunday, series play every two or three nights with no back-to-backs, the conference finals alternate nights, and the Finals start on a Thursday. Every game of a series shows on the calendar and in the scores bar once the matchup is set, with "if necessary" on the games that may not be played. One day sims one night, and injuries heal at the same pace as in a classic league.',
	},
	{
		n: 465,
		date: "2026-11-23",
		text: "Live games in shared leagues: several of you can live sim your own games at the same time, and nobody waits on anyone else's. Every game being played live shows at the top of the screen with its score and clock; tap one to watch from where it is. Until the final buzzer on the screen playing it, the game looks in progress everywhere: LIVE with the score on the Daily Schedule, the team schedule and the scores bar, and no final in the box score, standings, playoff bracket or news. In the regular season, once a later day is simmed the result shows for everyone not watching. In the playoffs, the next day waits for every live game to finish.",
	},
	{
		n: 464,
		date: "2026-11-23",
		text: "National broadcasts now show before tipoff: a game on a national network has the network's tag on its box on the Daily Schedule and the team schedule, beside it in the scores bar, and next to the next game on the dashboard. A night's pick can still change as records change, until it's the next night.",
	},
	{
		n: 463,
		date: "2026-11-23",
		text: "Real Calendar leagues: the team calendar has a new look, like a team's own schedule page. Home nights are filled in black, each game has the opponent's logo and name, and played games show a green W or red L with the score (tap a game for its box score). Today is outlined in red.",
	},
	{
		n: 462,
		date: "2026-11-23",
		text: "Real Calendar leagues: the smart CPU GMs' last days of trading before the deadline now cover the same stretch of games, and meet as often, as in a classic league (they had about half as many).",
	},
	{
		n: 461,
		date: "2026-11-23",
		text: "3D game: national broadcasts. A team looks file can now bring national networks' score bugs. Each night's biggest game (the two best teams going in) is on that night's network, and every playoff game is national, with the Finals on its own network. Custom score bugs can also show where a team stands (\"11-3 (2nd IN EAST)\"), swap the records for timeouts or fouls once a side is in the bonus, and show the playoff series.",
	},
	{
		n: 460,
		date: "2026-11-23",
		text: "Box scores: the game's date moved out of the banner into the All games this day bar, which now has a Daily Schedule button to jump to that whole day.",
	},
	{
		n: 459,
		date: "2026-11-23",
		text: "Real Calendar leagues: injuries, trade cooldowns and CPU trades and signings now run at exactly the same pace per game as classic BBGM, so a calendar season is no harder or easier. The month calendar is now on Daily Schedule, your Schedule page and the dashboard, and the scores bar goes night by night: the season so far, today and the next 5 nights, each with its weekday and date.",
	},
	{
		n: 458,
		date: "2026-11-23",
		text: "Draft night: everyone wears proper trousers down to their shoes, with socks to match, instead of shorts. Each prospect comes in his own suit, from dark classics to bold colors, with his own shirt and tie (or none), and it's the same one every time you watch him. His tie is no longer in the colors of the team that drafts him. The commissioner is now bald with thin glasses, in a navy pinstripe suit, pale blue shirt and navy tie. The shot of the commissioner at the podium no longer lags.",
	},
	{
		n: 457,
		date: "2026-11-23",
		text: "Draft night: the family hug at the table is a real hug now. The player and his mom or dad come in close and wrap their arms right around each other, rocking a little, him bending down over his mom (more the taller he is), with back pats in a hug with his dad or brother, then a step back before he lets go. The camera goes in tight over their shoulder on his face, like the broadcast. Photographers' flashes no longer white out the picture.",
	},
	{
		n: 456,
		date: "2026-11-23",
		text: "Smart CPU GM: a team clearing cap room for a free agent now asks for a pick back when the team taking the salary gains plenty from it, and weighs every team with room instead of the first that would take it.",
	},
	{
		n: 455,
		date: "2026-11-23",
		text: "Draft fixes for shared leagues. Once a stretch of picks was running because everyone had readied up, Ready for the next pick and Not ready didn't work until it stopped, so the draft could run on to your pick. Both now work at any time: the pick being made finishes and the draft waits. And Sim one pick makes one pick, even if your team had readied up further.",
	},
	{
		n: 454,
		date: "2026-11-23",
		text: "3D game, New sim (Global Settings, 3D Game Sim): players run with their own stride. Their steps go about as quickly as a real player's of their height at that pace, so going hard they take long strides instead of quick little ones, and a jog lengthens smoothly into a run and a run into a sprint. Each player also gets his own way of running, walking and sitting in his stance, picked from his ratings.",
	},
	{
		n: 453,
		date: "2026-11-23",
		text: "Draft night looks more like the broadcast again. Before each pick is read, the camera is down among the tables looking up at the big board, with the picks coming up and the team on the clock under them, and the lights over the stage glaring into the lens. The arena's ribbon boards glow blue for the draft. After the pictures, the player walks off the back of the stage and the commissioner goes back to the podium, seen from the end of the stage. The live draft room on the Draft page also no longer drops out for a pick when it can't load right away: it keeps trying.",
	},
	{
		n: 452,
		date: "2026-11-23",
		text: "3D game: more of each possession plays at real speed. The ball brought up the floor still runs by fast, but the picture now slows down about five seconds before each shot, turnover or foul (it was about three), so you see the play that leads to it. To watch every possession whole at real speed, turn off Fast-forward to the action in the live game's settings (the button next to Key plays).",
	},
	{
		n: 451,
		date: "2026-11-23",
		text: "Global Settings has a new 3D Game Sim switch, kept on each device, for trying the new 3D game while it is being built. It stays on Current, today's 3D game, unless you change it. New is early: for now it only changes how players get about the floor, each moving the way his own ratings let him.",
	},
	{
		n: 450,
		date: "2026-11-23",
		text: "Leagues with the smart CPU GM sim faster: about 15% less time over a season, and its trade market moments about a fifth quicker. The CPU teams make exactly the same moves as before.",
	},
	{
		n: 449,
		date: "2026-11-23",
		text: "3D game: score bugs can now show a team in the broadcast's own colors (the Heat in black, the Raptors in black, the Knicks in MSG's darker blue), set figures the way a broadcast does (a narrow 1), and slide FOULS aside when BONUS shows. A superscript 4TH now sits level with the top of the 4.",
	},
	{
		n: 448,
		date: "2026-11-23",
		text: "Leagues on the Real Calendar now show today's date at the top of every page, with the year and the real day of the week (Wed, Nov 12, 2025), and the season named the NBA way (2025-26). Tap it for the new Calendar page: a month at a time for any team, with home games shaded, results, back-to-backs, playoff games, the trade deadline and the All-Star Game, or how many games are on each night across the league.",
	},
	{
		n: 447,
		date: "2026-11-23",
		text: "Draft night looks more like the real broadcast. The commissioner reads each pick square on at a dark lectern, team-color panels either side of him. At his table the player faces the stage, with the room, the photographers and the stands behind him, and hugs each of his family. He walks up to the stage through the smoke, is handed his cap at the foot of the steps and puts it on, and hugs the commissioner, seen from behind the commissioner looking out at the room. The arena is darker, with full stands all the way round and black tablecloths.",
	},
	{
		n: 446,
		date: "2026-11-23",
		text: "3D game: score bugs can now show timeouts running up and down and the home team's lead (THE DIFF +4), the way some local broadcasts do, and a bug made bigger to read on a phone no longer runs off the side of the screen.",
	},
	{
		n: 445,
		date: "2026-11-23",
		text: "Real Calendar schedules are now built the way the NBA builds them, for leagues that don't play a real NBA season: road trips loop through nearby cities (about as many miles as NBA teams really fly), no back-to-backs across the country, a few two-game series in the same arena, long road trips for teams whose arena is booked, and no games on Election Day or the night of the NCAA final. The All-Star break now runs Friday to Wednesday.",
	},
	{
		n: 444,
		date: "2026-11-23",
		text: "CPU teams in leagues on the Real Calendar now look for trades on every one of the last five nights before the trade deadline. Before, they skipped about half of those nights.",
	},
	{
		n: 443,
		date: "2026-11-23",
		text: "Every team now has a place on the map, for Real Calendar travel: about 750 cities worldwide, so most regions are found on their own. A team with a made-up region can be given a Home city in Manage Teams.",
	},
	{
		n: 442,
		date: "2026-11-23",
		text: "3D game: some of the league's high-flyers now finish an open-floor dunk with a 360 - up off two feet, the ball tucked in at his chest as he spins all the way round in the air, then slammed down facing the rim. The rest still windmill it.",
	},
	{
		n: 441,
		date: "2026-11-23",
		text: "The Draft page now has the draft room in 3D at the top. Between picks it shows the team on the clock, with the cameras going round the room and cutting to the best players left, sat at their tables with their families. When a pick is made, it plays: the commissioner reads it, the player hugs his family and walks up to the stage. If a sim makes several picks at once, it shows yours, then a league mate's, then the last one. The X hides it.",
	},
	{
		n: 440,
		date: "2026-11-23",
		text: "Draft night: no two picks play out the same now. Where his family's table is, who's there with him, how he reacts when his name is read, what he does on the stage and where the cameras are all change from player to player. Each player always gets his own, so a replay is what you saw live.",
	},
	{
		n: 439,
		date: "2026-11-23",
		text: "Draft night is on for everyone now, whichever interface you use. Every pick on the Draft page has a play button too, so you can watch a player get picked as soon as it happens.",
	},
	{
		n: 438,
		date: "2026-11-23",
		text: "3D game: games get ready to watch about 10% faster on phones - the stretches the replay fast-forwards through (free throws, substitutions, timeouts, the walk up the floor) are no longer worked out a step at a time.",
	},
	{
		n: 437,
		date: "2026-11-23",
		text: "New league setting, Real Calendar (off unless you turn it on): every game gets a real date, from late October to the Finals in June, with back-to-backs, road trips and Christmas games. NBA-shaped leagues play a real NBA schedule, other leagues get one built like it. Each sim day becomes one night (about 165 in a season), and injuries count games, not days. Turn it on in Settings, under Schedule; it starts with the next regular season.",
	},
	{
		n: 436,
		quiet: true,
		date: "2026-11-23",
		text: "Seasons now run on a real calendar: every game has a date, from late October to the Finals in June, with back-to-backs, road trips and Christmas games. NBA-shaped leagues play a real NBA schedule, other leagues get one built like it. Each sim day is now one night (about 165 in a season), and injuries count games, not days. Starts with the next regular season; Real Calendar in Settings turns it off.",
	},
	{
		n: 435,
		date: "2026-11-22",
		text: "3D game: score bugs can now look like the real NBA broadcasts' - a BONUS mark that shows when a team is in the bonus, fouls written their way (FOULS: 4, FOUL LIMIT), 3RD-style quarters, clocks like :24 and :09.2, and the bug placed where the broadcast puts it. Score bugs also stay readable on phones.",
	},
	{
		n: 434,
		date: "2026-11-22",
		text: "Draft picks now happen at the draft, not on the team's home court: the floor is full of green room tables, and the stage has an LED wall, a podium and a tower in the picking team's colors next to the draft board. The commissioner reads the pick, the player gets up from his family's table and hugs his mom, walks up the aisle and onto the stage through the smoke, and shakes the commissioner's hand for the photos.",
	},
	{
		n: 433,
		date: "2026-11-22",
		text: "Draft walk-outs now play like draft night on TV: the pick is read out over the team's colors - round and pick, SELECTION, then his name - and on his way to center court the broadcast bar shows his school, age and size, true facts about him, the next picks in the draft order and the best players still on the board, then the next team on the clock.",
	},
	{
		n: 432,
		date: "2026-11-22",
		text: "3D game: every team can have its own score bug, like its local TV broadcast's (Manage Teams, Score bug next to each team, or in a team looks file). You see your own team's bug when it plays and the home team's otherwise. Score bugs can now also use their own fonts, angled panels and team-colored gradients.",
	},
	{
		n: 431,
		date: "2026-11-22",
		text: "CPU teams value first-round picks a little more in trades, so they give up fewer firsts for older role players and more for real starters.",
	},
	{
		n: 430,
		date: "2026-11-22",
		text: "3D game: joining a league-mate's live game late no longer leaves the 3D stuck loading on a phone that runs short of memory getting it ready - it loads a lighter version of the game instead, or plays it on the 2D court.",
	},
	{
		n: 429,
		date: "2026-11-22",
		text: "3D game: players are back to the build they had before the new proportions - the bigger head and sturdier arms and legs - with all the new moves kept.",
	},
	{
		n: 428,
		date: "2026-11-22",
		text: "3D game: shooters hold the guide hand up beside the shooting arm after the release instead of dropping it to the forehead - and a player walking the ball up under pressure is bent over it like a real dribbler.",
	},
	{
		n: 427,
		date: "2026-11-22",
		text: "3D game: arms reaching up - dunks, blocks, rebounds, jump shots - keep their own length, the shoulders coming up with them the way a real player's do, instead of the arms stretching out long and thin.",
	},
	{
		n: 426,
		date: "2026-11-22",
		text: "3D game: moves fitted to motion capture of real players - spin moves bent low over the ball and whipped round off the plant, drives that lean hard into the first steps, pull-ups that sit down into the legs instead of leaning back, and shot fakes that stay down in the knees. And the ball no longer jumps in a player's hands as he picks up his dribble.",
	},
	{
		n: 425,
		date: "2026-11-22",
		quiet: true,
		text: "3D game: players are built like real pro players: a smaller head, longer legs and longer arms, shoulders up where a man's are. They run and step to fit their new legs, too: no more dropping into a backpedal or a defensive slide in a frame.",
	},
	{
		n: 424,
		date: "2026-11-22",
		text: "3D game: the players are quicker to draw, so games run smoother on phones - and the picture stays sharp instead of going blocky when a phone falls behind.",
	},
	{
		n: 423,
		date: "2026-11-21",
		text: "3D game: everyone's players are now the ones rebuilt in Blender - one smooth body with real muscle on their shoulders, arms and calves. The 3D Players setting is gone.",
	},
	{
		n: 422,
		date: "2026-11-21",
		text: "3D game: defensive slides are lower, like a real defender's, measured from motion capture of a defender sliding side to side - knees bent past a right angle as the feet come together, chest out over the knees, and the knees out over the toes instead of straight-legged from the front.",
	},
	{
		n: 421,
		date: "2026-11-21",
		text: "3D game: the stanchions holding up the baskets are rebuilt in Blender as solid 3D pieces - a padded base and post, and a boom with a brace and cross-bars out to the backboard - instead of flat shapes.",
	},
	{
		n: 420,
		date: "2026-11-21",
		// (Its setting is gone: 423 says what is so now.)
		quiet: true,
		text: "3D game: new players to try - the same players rebuilt as one smooth body in Blender, with real muscle on their shoulders, arms and calves. Turn them on in Settings under 3D Players: Blender (beta). Classic stays the default for now.",
	},
	{
		n: 419,
		date: "2026-11-21",
		text: "CPU trades: a team now knows which of its players it wouldn't pay to re-sign, and takes a fair offer for him before the deadline instead of holding out and watching him leave for nothing. In test leagues good players walking away from losing teams for nothing fell by almost two thirds. The CPU trade market also thinks a little faster, and answers your trade offers faster.",
	},
	{
		n: 418,
		date: "2026-11-21",
		text: "CPU trades rebuilt to work like real front offices. Every team now sizes up its situation each time the trade market meets, scouts every player in the league, and puts up for trade anyone it would trade - starting with players about to leave in free agency, every time until the deadline. Each player goes to every team that could really use him, so a player lots of contenders want fetches what he's worth, and prices come from the whole league, not just the best teams. A first-round pick packaged with players nobody wants is now counted as the first it is. As the deadline nears, contenders take more risk to win now and losing teams move players before they walk. In test leagues more of the league's best players changed teams, buyers were better off for it, and titles were spread across more teams.",
	},
	{
		n: 417,
		date: "2026-11-21",
		text: "3D game: players now run the way real people do, measured from motion capture of real runners and a real speed dribble. The back leg stays straight as it leaves the floor before the heel folds up, arms swing in time with the legs instead of a beat behind, and runners lean into it with their shoulders turning. Speed dribbles are lower and harder, with the free arm pumping.",
	},
	{
		n: 416,
		date: "2026-11-21",
		text: '3D game: the "Realistic (beta)" players are gone, and so is the 3D Players setting - everybody sees the Classic players. New, more realistic players are being built to replace them.',
	},
	{
		n: 415,
		date: "2026-11-21",
		text: "3D game: defenders on the far side of the floor now guard from in front, between their man and the basket, the way they do on the near side, instead of standing off to his side so the camera could see the shooter. That includes the man on the ball, closeouts on jump shots and help stepping up.",
	},
	{
		n: 414,
		date: "2026-11-21",
		text: "3D game: a player driving to the basket no longer turns sideways partway through the drive - he faces where he's going. Drives also bend around the defender instead of running in dead-straight lines.",
	},
	{
		n: 413,
		date: "2026-11-20",
		text: "CPU trades: teams now count a late first-round pick's real chance of turning into a good player, so contenders stop throwing firsts at older bench players. In test leagues that cut firsts paid for role players 27 or older by more than a third, while more of the league's best players changed teams and fewer good players walked away from losing teams for nothing.",
	},
	{
		n: 412,
		date: "2026-11-20",
		text: "The 3D game is ready sooner: getting a game ready to watch in 3D now takes about 15-20% less time on iPhones and about 10% less on Android and computers. The games play out exactly the same as before.",
	},
	{
		n: 411,
		date: "2026-11-20",
		text: "CPU trades: contenders can now land real star trades. A team selling a star counts the players it gets back at what they're worth on the market, not just to itself, and a buyer can put up to six pieces in an offer. In test leagues twice as many of the league's best players changed teams, and half as many firsts were paid for older role players. The CPU trade market takes a little longer to think each time it meets.",
	},
	{
		n: 410,
		date: "2026-11-20",
		text: "Smart CPU: each trade market round runs a little faster. The trades are the same; the CPU just stops redoing work it had already done while trimming offers.",
	},
	{
		n: 409,
		date: "2026-11-20",
		text: "Watching a league mate's live game in 3D: the 3D game starts loading as soon as the \"Watch ... live?\" question pops up, so it's ready sooner after you tap Watch. While it loads, the score, plays and box score keep up with the game instead of sitting at 0-0, and leaving the page and coming back no longer starts the loading over.",
	},
	{
		n: 408,
		date: "2026-11-20",
		text: "CPU trades: a team now sees that its own first-round pick a few years out could become a top pick if it falls apart, and prices it that way, so good teams stop throwing in far-off firsts as if they were sure to land late. Every team's pick is now judged against where the rest of the league is headed.",
	},
	{
		n: 407,
		date: "2026-11-20",
		text: "Smart CPU: the offseason advances faster. The CPU trade market no longer meets as the draft opens or right after it (it hardly ever made a deal there), and teams clearing cap room in free agency work it out about twice as fast. On a long trade market, the phone in charge of simming keeps the league marked busy, so another phone can't start the same step.",
	},
	{
		n: 406,
		date: "2026-11-20",
		text: "League setup and Settings: on a phone the page no longer slides sideways. The Filter settings box sits on its own line above the buttons.",
	},
	{
		n: 405,
		date: "2026-11-20",
		text: "CPU free agency: a team clearing cap room for a free agent now counts a player it sends away at what other teams would pay for him, so it sends its worst contracts, or gets a pick back, instead of giving good players away for nothing.",
	},
	{
		n: 404,
		date: "2026-11-20",
		text: "CPU trades: teams can now put together a real offer for a player on a big contract. They send the salary the trade needs in the contracts they'll miss least, then add the picks or young players the other team wants. Losing teams sell expensive veterans instead of letting them walk for nothing, and contenders can actually trade for them.",
	},
	{
		n: 403,
		date: "2026-11-20",
		text: "The next-game spread in the top bar now updates as soon as a starting five changes (auto sort, dragging the roster, Keep auto sorted, or a league mate's changes), so it always matches the Daily Schedule.",
	},
	{
		n: 402,
		date: "2026-11-20",
		text: "Daily Schedule: whoever is in charge of simming gets a Sim CPU games button at the bottom of the page (where everyone else sees Sim here). It sims every game today that no user team is playing in, so only the user games are left.",
	},
	{
		n: 401,
		date: "2026-11-20",
		text: "CPU drafts: teams draft for themselves. A rebuilding team takes the young players with upside it can build around instead of the older, ready players contenders would want, and when it can't tell two prospects apart it takes the one higher on the board.",
	},
	{
		n: 400,
		date: "2026-11-20",
		text: "CPU trades: teams no longer give up useful players just to collect far-off draft picks at prices nobody really pays, a first sent along with filler contracts now costs what a first is worth, and pointless swaps between teams out of the race are gone - both sides have to come out clearly ahead, trades made to clear cap room included.",
	},
	{
		n: 399,
		date: "2026-11-20",
		text: "CPU teams now judge whether a young player will re-sign by how good the team should be when his contract runs out, not by how bad it is today - so rebuilding teams keep the young players they're building around instead of selling them for spare parts, and making the team better now counts toward keeping a young star happy.",
	},
	{
		n: 398,
		date: "2026-11-20",
		text: "Game pages and live games: the Shots button is gone from the bottom menu. The shot chart is still right under the game flow, so the Game Flow button takes you to both.",
	},
	{
		n: 397,
		date: "2026-11-19",
		text: "Game pages: on a phone the recap's headline and story are centered on the screen.",
	},
	{
		n: 396,
		date: "2026-11-19",
		text: "Game pages: the Recap button in the bottom menu takes you all the way back to the top of the page, score banner and all.",
	},
	{
		n: 395,
		date: "2026-11-19",
		text: 'League list: shared cloud leagues now show your own team and logo instead of "Multi Team Mode". It updates the next time you open the league.',
	},
	{
		n: 394,
		date: "2026-11-19",
		text: "Roster page: Auto sort, Reset playing time, Keep auto sorted and Play Through Injuries are back above the depth chart, small and tucked beside your team's info (under the logo on a phone). Play Through Injuries opens as a little panel over the page, so nothing jumps around.",
	},
	{
		n: 393,
		date: "2026-11-19",
		text: "Player highlights: watching a player's highlights from a game now has just a back arrow (previous highlight), a forward arrow (next highlight) and the speed menu.",
	},
	{
		n: 392,
		date: "2026-11-19",
		text: "Team pages: the Roster button in the bottom menu takes you all the way back to the top of the page.",
	},
	{
		n: 391,
		date: "2026-11-19",
		text: "Box scores: each team's box score now has its own quarter picker next to its menu, so you can look at one team's 3rd quarter while the other shows the whole game. It replaces the quarter picker that sat at the bottom left of the game page.",
	},
	{
		n: 390,
		date: "2026-11-19",
		text: "Live games: fixed a rare glitch where the box score's player stats stopped counting (everyone at 0) while the score kept going.",
	},
	{
		n: 389,
		date: "2026-11-19",
		text: "Box scores list your team first - the box score, the players on the floor, rotations and lineups - in live games and in the game log. The quarter picker at the bottom left of the live game is gone.",
	},
	{
		n: 388,
		date: "2026-11-19",
		text: "Game pages: the recap is centered on the page.",
	},
	{
		n: 387,
		date: "2026-11-19",
		text: "Game pages: no more section headings (Recap, Box Score and so on) - the menu at the bottom shows where you are. The line, season series, standings and recent games now sit at the foot of the page instead of next to the recap.",
	},
	{
		n: 386,
		date: "2026-11-19",
		text: "Live games: ball handlers keep the ball away from their defender. A left/right mix-up had them switching it over toward him; now, with a defender close, the ball is on his far side about two times in three, and three in four on the move.",
	},
	{
		n: 385,
		date: "2026-11-19",
		text: "Game pages: Game Flow now has its own button in the menu at the bottom, to jump straight to it.",
	},
	{
		n: 384,
		date: "2026-11-19",
		text: "Smart CPU: CPU teams trade picks more sensibly. Each team now judges its own title chances correctly (the favorite was overrating every role player), a seller can't demand two firsts when the buyer has other players just as good on offer, and a team only makes a trade when it's clearly better off, not by a hair it can't be sure of. Expect fewer firsts spent on role players and fewer pointless swaps.",
	},
	{
		n: 383,
		date: "2026-11-19",
		text: "Game pages: \"All games this day\" now shows each team's record, the pregame line, and each team's top performer with points/rebounds/assists. The recap no longer repeats the game leaders already in the header, and the header's leaders sit a little lower.",
	},
	{
		n: 382,
		date: "2026-11-19",
		text: "Game pages: the recap now comes first, then the box score.",
	},
	{
		n: 381,
		date: "2026-11-19",
		text: "Live games: no more long necks when players bend down. Bent over for the ball or slapping the floor, their head drops toward the ball and sits on their shoulders, instead of sticking out on a stretched neck.",
	},
	{
		n: 380,
		date: "2026-11-19",
		text: "Live games: dribbling looks more like the real thing. Pushing it up the floor, players run tall on a full stride and push the ball out in front, catching it at the waist; walking it up with nobody near, they stand up instead of crouching; and the free arm swings with the stride, or stays low and ready sizing up. Dribbling left-handed, the right arm now comes up to hold off a defender too.",
	},
	{
		n: 379,
		date: "2026-11-19",
		text: "Live games: players' heads stay on their necks. On crossovers, in-and-outs, spins, leaning jumpers and stumbles, the head no longer comes away from the body.",
	},
	{
		n: 378,
		date: "2026-11-19",
		text: "Smart CPU: a CPU team shopping for an upgrade now takes the best deal on offer to it, not just the first one a seller wants. Teams spend their firsts on better players and give fewer of them away for role players.",
	},
	{
		n: 377,
		date: "2026-11-19",
		text: "Smart CPU: CPU teams value the future more. A title five years away now counts about 77% as much as one this season (it was 59%), so draft picks and young players are worth more to every team, and it takes a bigger upgrade for a contender to give up a first.",
	},
	{
		n: 376,
		date: "2026-11-19",
		text: "Smart CPU: CPU teams judge trades more accurately. They no longer count on old players coming back who they would never re-sign, so they stop dumping veterans for worse players, and they no longer overrate what makes one role player different from another of the same rating, so they make fewer trades that only look good on paper.",
	},
	{
		n: 375,
		date: "2026-11-19",
		text: "Live games: no more heads poking out in front on a stretched neck. Running, sprinting, driving and down in a defensive stance, players keep their head up over their shoulders while their body leans into it.",
	},
	{
		n: 374,
		date: "2026-11-19",
		text: "Live games: players run, jog and walk more like real ones. Running, they stay upright, push off a straight back leg and pump their arms bent at the elbow instead of holding them out in front; walking, their arms hang loose at their sides.",
	},
	{
		n: 373,
		date: "2026-11-19",
		text: "Realistic players for 3D games is now a setting of its own in Global Settings (3D Players: Classic or Realistic), instead of in the court's gear menu. Classic stays the default.",
	},
	{
		n: 372,
		date: "2026-11-19",
		text: "Live games: try the new Realistic (beta) option for 3D Players in Global Settings. Players are drawn as real human bodies in their team's jersey and baggy shorts, with each player's face on a 3D head. It's an early version and can be slower on older phones; the refs and coaches stay as they were.",
	},
	{
		n: 371,
		date: "2026-11-19",
		text: "Smart CPU: CPU teams stop selling their young potential stars for spare parts and far-off draft picks. A team now values the players it trades for by what they do for it, and picks two or more drafts away are no longer priced like sure things.",
	},
	{
		n: 370,
		date: "2026-11-18",
		text: "Live games: defenders guard more like real ones. The man on the ball stays down in his stance as he slides, backs up and steps up with the ball handler, instead of walking or jogging upright beside him, and every defensive slide sits lower and wider with the arms out.",
	},
	{
		n: 369,
		date: "2026-11-18",
		text: "Smart CPU: making the playoffs and going out in the first round no longer counts as a good season for a CPU team. Only winning playoff series does, so a team stuck around 43 wins gains nothing from staying there and has more reason to build toward a real contender.",
	},
	{
		n: 368,
		date: "2026-11-18",
		text: "Smart CPU: CPU teams now sell players who are about to walk in free agency instead of holding out for a price nobody pays and losing them for nothing. A player in the last year of his deal is worth his full trade value only as far as he is likely to re-sign.",
	},
	{
		n: 367,
		date: "2026-11-18",
		text: "Live games: a player who's hot gets hyped. Make three shots in a row and he pumps his fist; keep the streak going and he lets out a roar. An and-one dunk gets a roar too.",
	},
	{
		n: 366,
		date: "2026-11-18",
		text: "Smart CPU: when a CPU team trades for a player, it now offers what the selling team actually values, like young players and picks other teams would pay for, instead of filler. And a team taking on salary so another team can sign a free agent now wants to be paid for its cap room.",
	},
	{
		n: 365,
		date: "2026-11-18",
		text: "Smart CPU: CPU teams no longer hand the league's best teams a big upgrade for scraps. A team selling a player another team wants far more than anyone else now holds out for a fair share of what the deal is worth, so contenders have to pay real value, like young players or good picks, for stars.",
	},
	{
		n: 364,
		date: "2026-11-18",
		text: "New look (Look: Refreshed): in a game's header, each team's name is back where it was, with its points, rebounds and assists leaders tucked beside its record under the name.",
	},
	{
		n: 363,
		date: "2026-11-18",
		text: "New look (Look: Refreshed): a game's header shows each team's points, rebounds and assists leaders in small print under its record (on a phone, just under the header), each linked to the player.",
	},
	{
		n: 362,
		date: "2026-11-18",
		text: "New look (Look: Refreshed): in a live game, the Live button at the bottom scrolls all the way back to the top of the window.",
	},
	{
		n: 361,
		date: "2026-11-18",
		text: "New look (Look: Refreshed): the standings, the playoff bracket, the trade summary and player pages are back to the stock BBGM look. The new look now only changes the game page, the live game and the team page.",
	},
	{
		n: 360,
		date: "2026-11-18",
		text: "New look (Look: Refreshed): a game's header shows the season and day under FINAL (\"2024 Day 45\", to that day's schedule), with the playoff series by it. Each team's arrows are easier to see in its own colors, and the Game Log bar no longer sits over the game.",
	},
	{
		n: 359,
		date: "2026-11-18",
		text: "New look (Look: Refreshed): on a team page, Play Through Injuries sits on the row with Auto sort and Reset playing time and folds open under it, instead of stretching across the whole window.",
	},
	{
		n: 358,
		date: "2026-11-18",
		text: "New look (Look: Refreshed): team and player pages are back to the classic header - the title bar with its dropdowns, the team's record, payroll and links, the player's picture and bio - while keeping the one long team page, the menu at the bottom and the game tiles. In a box score, Traditional / Advanced / Rotations sit next to the Box Score heading.",
	},
	{
		n: 357,
		date: "2026-11-18",
		text: "New look (Look: Refreshed): a team's header has everything the classic team page had - rating (tap for healthy), MOV, age, payroll (tap for any penalty) with its cap status, salary cap, hard cap and profit, with the record and playoffs linked as before. Auto sort, reset playing time, keep auto sorted and Play Through Injuries share a row. The player header's face fills it, with a bigger last name.",
	},
	{
		n: 356,
		date: "2026-11-18",
		text: "New look (Look: Refreshed): a team's page is one long page - its roster, every game of the season as a tile (tap one for its box score; pick any year by the team's name), finances, picks and transactions - with its record and key numbers in its header. A box score is its own page, with each team's previous and next game arrows, the replay by FINAL, all of that day's games, and a table for each team. The player header is laid out like HoopsJunkie's, and the menu at the bottom now follows your scrolling.",
	},
	{
		n: 355,
		date: "2026-11-18",
		text: "Smart CPU: free agency sims about a third faster, and the season a little faster. CPU teams make exactly the same moves as before; they just no longer re-price every coming draft class each time a free agent signs.",
	},
	{
		n: 354,
		date: "2026-11-18",
		text: "New look (Look: Refreshed): the box score has Traditional and Advanced tabs on BBGM's own table, with its three-dot menu to customize columns. On/Off is easier to read, and the menu at the bottom of a game fits on a phone without sliding. Player pages get the same bottom menu (Overview, Stats, Ratings, Career, More) and keep the player's name pinned at the top as you scroll; On The Floor With is gone there.",
	},
	{
		n: 353,
		date: "2026-11-18",
		text: "New look (Look: Refreshed): box scores open as fast as the classic ones. The phone box score and rotations use BBGM's own tables again. A game's score stays pinned at the top as you scroll, and the team header is the same on every team page. Four Factors and the repeated rotation, lineup and on/off charts are gone from the game page. The player page's face is bigger.",
	},
	{
		n: 352,
		date: "2026-11-18",
		text: "New look (Look: Refreshed): tapping a section in the menu at the bottom of a box score or the live game now lands it right under the court or team header, instead of a little short of it.",
	},
	{
		n: 351,
		date: "2026-11-18",
		text: "New look (Look: Refreshed), phone box score: each player has the ratings and stats button by his name instead of his number, and the faces are a little bigger without the grey circle behind them.",
	},
	{
		n: 350,
		date: "2026-11-18",
		text: "New look (Look: Refreshed): the team header on team pages loses the little stripes that sat on its tabs.",
	},
	{
		n: 349,
		date: "2026-11-18",
		text: "New look (Look: Refreshed): a box score's header now shows each team's top scorer, and on the game log the season picker sits next to the team's name, sized like the buttons by it. The team's strip is in its colors again where it had come up gray.",
	},
	{
		n: 348,
		date: "2026-11-18",
		text: "Fixed the new look (Look: Refreshed) on phones: a box score's header lost its team colors and the score slid under the quarter scores, and some pages could be dragged sideways.",
	},
	{
		n: 347,
		date: "2026-11-18",
		text: "A new look you can turn on in Global Settings (Look: Refreshed). Team pages, box scores and player pages get team-colored headers, and standings, playoffs and trades show each team in its colors. A box score becomes one page with a menu at the bottom. Phones get a box score you can pick the columns for, plus rotations, lineups and on/off from each game, also on the live game. Classic stays the default.",
	},
	{
		n: 346,
		date: "2026-11-17",
		text: "Smart CPU: CPU teams' players now re-sign as willingly as players on a human's team. Before, CPU teams' players tested free agency far more often, so CPU teams lost their stars for nothing about twice as often as you would.",
	},
	{
		n: 345,
		date: "2026-11-17",
		text: "Smart CPU: CPU teams now spend to win, not to save money. They use their cap room in free agency (looking every day and weighing who is really still out there), make room by trade for a free agent who is a clear upgrade, keep young players they used to let walk, see when a player's injury runs into next season, and better judge who will re-sign.",
	},
	{
		n: 344,
		date: "2026-11-17",
		text: "3D: on a pick-and-roll the screener sets the screen beside the ball handler's defender, level with him, instead of squeezing in between the two of them.",
	},
	{
		n: 343,
		date: "2026-11-17",
		text: "A playoff game's box score now says the round, which game of the series it was and where the series stands under the score, like: 1st round · Game 3 · BOS leads 2-1. Tap it for the bracket.",
	},
	{
		n: 342,
		date: "2026-11-17",
		text: "3D: when a ball handler sizes up his man and then drives or pulls up, his last move (a hesitation, an in-and-out or a jab) leads straight into it instead of him standing there after it.",
	},
	{
		n: 341,
		date: "2026-11-17",
		text: "3D: on a pick-and-roll the screener's defender is set for it as the screen comes: sitting back near the foul line in a drop, or up level with the screen to hedge or switch. Screens are set before the ball handler comes by, a defender who ends up right on a jump shooter always gets a hand up, and a post player's defender is on his back as he starts backing him down.",
	},
	{
		n: 340,
		date: "2026-11-17",
		text: "Shared leagues: a trade or signing that uploads after a sim no longer wipes that sim's games, stats and injuries for the players involved, and a sim that uploads after your move no longer undoes it. Steps a league mate's phone runs (a draft pick, the next phase) now hold everyone's moves like a sim does, and if your own game ends the regular season or the finals, the next phase starts with the next sim from whoever is in charge of simming.",
	},
	{
		n: 339,
		date: "2026-11-17",
		text: "3D: a ball handler keeps the ball away from the defender in front of him, switching it to the far hand with a crossover, or between the legs when he's sizing up a defender who's tight on him.",
	},
	{
		n: 338,
		date: "2026-11-17",
		text: "Shared leagues: CPU teams now only trade and sign on the device in charge of simming, so your own last draft pick or your own game no longer freezes your phone while the CPU thinks, and league mates' teams no longer show up as CPU trade offers. Saving League Settings now only changes what you changed, Auto Play holds everyone's moves until it's done, and Sim here waits until the current sim finishes.",
	},
	{
		n: 337,
		date: "2026-11-17",
		text: "3D: a defender guarding the ball plays an arm's length off the ball handler and gives ground as he comes, instead of standing in his chest, and a dribble at a defender goes by his hip instead of straight through him.",
	},
	{
		n: 336,
		date: "2026-11-17",
		text: "Shared leagues: while free agency is being simmed, league mates' signings and other moves wait until the sim is uploaded, the same as during the season, so a long free agency day can't overwrite them.",
	},
	{
		n: 335,
		date: "2026-11-17",
		text: "Shared leagues: notifications wait again while you're playing or watching a live game, so they don't spoil a score, and come through as one when it ends. This time a phone closed in the middle of a game still gets them within about 15 minutes, and nothing waits more than 45.",
	},
	{
		n: 334,
		date: "2026-11-17",
		text: "Smart CPU now keeps the game's normal rules: turning it on no longer brings in the realistic free agency and contract rules (the MLE and the rest), it just makes the CPU teams smarter. In League Settings, Difficulty and Smart CPU are one box at the top: one Difficulty sets trading, signing and revenue together, or set any of them on its own (Sync puts them back together).",
	},
	{
		n: 333,
		date: "2026-11-17",
		text: "Shared leagues: a phone that stopped getting notifications now signs itself back up when you open the app. There's also a Re-register button under Phone notifications on the Multiplayer Sync page, if they ever stop coming.",
	},
	{
		n: 332,
		date: "2026-11-17",
		text: "3D: a player stripped of the ball now looks to the official for the call, and one whose pass is picked off puts his hands on his head. Also fixed: the ball snapping into the hands of a player who never went to get it, a defender drifting into a player going up for a layup, and crossovers going the opposite way from where the dribbler moves.",
	},
	{
		n: 331,
		date: "2026-11-17",
		text: "Smart CPU: CPU teams that aren't the favorites now play for a deep playoff run too, not just the title, so when one team is far ahead the rest still trade to get better during the season. CPU teams also rarely pass a player they just traded for straight on to someone else.",
	},
	{
		n: 330,
		date: "2026-11-17",
		text: "3D: players' whole bodies lean with how they move: tipped forward bursting off, sat back pulling up, leaning into a hard cut. Two players who run into each other (a screen, a drive, a closeout) both rock back off the hit, and players fighting for position in a post-up or box-out lean on each other.",
	},
	{
		n: 329,
		date: "2026-11-17",
		text: "Shared leagues: catching up after time away is quicker when the connection stalls partway. The app no longer stops to reconnect in the middle; it fetches the rest another way and reconnects once you're caught up.",
	},
	{
		n: 328,
		date: "2026-11-17",
		text: "Smart CPU now works with Realistic Front Offices off: free agency, re-signing, the trade screens and your trade difficulty stay as they are, but CPU teams trade with each other all season, sign, re-sign and draft by what actually helps them win, and won't take a trade that goes against where they're headed or helps a rival contender more than it helps them.",
	},
	{
		n: 327,
		date: "2026-11-17",
		text: "Shared leagues: phone notifications work again. Holding a device's notifications while it was in a live game (yesterday's change) kept them from going out at all, so it's off for now: you may get a score while you're still watching that game.",
	},
	{
		n: 326,
		date: "2026-11-16",
		text: 'Recaps: the prompts you copy into Claude or ChatGPT now ask for American English ("offense", not "offence"), and they hand the AI every title season, playoff run and award count already worked out, so a recap no longer comes back with "a third title in seven seasons" when it was five in ten.',
	},
	{
		n: 325,
		date: "2026-11-16",
		text: "Shared leagues: phone notifications no longer spoil a game you're in the middle of. While you're playing a live game or watching a league mate's, notifications (like the day's scores) wait and come through as one once the game ends on your screen or you leave it.",
	},
	{
		n: 324,
		date: "2026-11-16",
		text: "Shared leagues: watching a league mate's live game, switching to another tab or app for a bit (during the warm-ups, say) no longer drops you out of watching. Before, coming back could leave your screen playing the game on its own with its own controls while theirs was still playing it.",
	},
	{
		n: 323,
		date: "2026-11-16",
		text: '3D: a play-in game\'s score bug now says it\'s a play-in game and shows both teams\' seeds (like "Play-In · 10 CHA vs 9 NYK") instead of "Game 1".',
	},
	{
		n: 322,
		date: "2026-11-16",
		text: "3D: players move less like robots, especially on phones. Defenders in their stance move smoothly instead of in little ticks, turning in place is a step at a time instead of tapping their feet, shots, passes and catches flow through each motion, and each player bounces to his own rhythm instead of the whole defense in lockstep.",
	},
	{
		n: 321,
		date: "2026-11-15",
		text: "3D: zoomed in, the basket no longer sits at the edge of the picture or off the top of it. In a half-court set the camera keeps the basket, its backboard and the baseline well inside the frame with the ball, and pulls back a little when it can't fit both.",
	},
	{
		n: 320,
		date: "2026-11-15",
		text: "3D: the zoomed-in camera now works like a TV camera operator. It leads the play up the floor instead of locking onto the basket behind it, settles on the basket being attacked once the offense sets up, and holds steady through small moves instead of chasing every step.",
	},
	{
		n: 319,
		date: "2026-11-15",
		text: "Shared leagues: the Auto Play Scheduler now says at the top who's in charge of simming, with a Sim here button to take it over from that page.",
	},
	{
		n: 318,
		date: "2026-11-15",
		text: "The Slam Dunk and Three-Point Contest pages no longer show a second, small face next to each contestant's name under their picture.",
	},
	{
		n: 317,
		date: "2026-11-15",
		text: 'Daily recaps now read like a newspaper\'s nightly roundup: a headline on the night\'s biggest story, a line on the rest, the top game first, then a short paragraph for every other game led by its final score ("Nuggets 116, Pelicans 108:"), with streaks, injuries, upsets and series news worked in. Headlines on daily and game recaps are written the way real wire headlines are, like "Young leads Pistons past 76ers 110-107" or "Rockets beat Bucks 119-112 in OT, take 2-0 series lead".',
	},
	{
		n: 316,
		date: "2026-11-15",
		text: "3D: games no longer get laggy and blurry on phones as they go on. The 3D court was holding on to more and more of the game in memory (twice as much by the fourth quarter); now it keeps only what is on screen, so the fourth quarter plays as smoothly as the first.",
	},
	{
		n: 315,
		date: "2026-11-14",
		text: "Shared leagues: a sim now keeps the league marked as simming from its first day to its last, so changes league mates make meanwhile wait and go in after it instead of colliding with it. With Smart CPU on, a long sim on a slow phone is no longer taken for a crashed one and run again on another device, and the CPU teams' trade and free agency plans carry over a reload or a league mate taking over the simming.",
	},
	{
		n: 314,
		date: "2026-11-14",
		text: "Win Probability on a game's page is much more accurate: it's now measured against tens of thousands of simmed games, so a team down 2 with the ball and 9 seconds left shows about 25% instead of 0%, and early leads count for less. Tap or drag across the chart and the play at that moment shows under the score (for games with play-by-play).",
	},
	{
		n: 313,
		date: "2026-11-14",
		text: "Smart CPU: the trading block's What are you looking for? choices now shape every team's offer. Ask for draft picks, prospects, the best current players, a position, a skill or a salary limit, and each team leads with that (or makes no offer if it has nothing it would give).",
	},
	{
		n: 312,
		date: "2026-11-14",
		text: "League Settings now has one switch for the CPU front offices: Smart CPU, under Game Modes. Realistic Front Offices and Front Office Difficulty are gone from the list - turning Smart CPU on turns on everything it needs. Leagues already using Realistic Front Offices keep running as they are.",
	},
	{
		n: 311,
		date: "2026-11-14",
		text: "New in League Settings: Smart CPU (Game Modes). Every CPU team is then run like a real general manager - each trade, signing, re-signing and draft pick judged by what it does to the team's title chances this season and the years ahead, and a good player sold only for the best offer around. The trading block, trade proposals and What would make this work show what the team would really do. It's off unless your league turns it on, and simming is slower with it.",
	},
	{
		n: 310,
		date: "2026-11-14",
		text: "3D: the game at 1x moves at real NBA tempo. Players' legs turn over as fast as a real player's (no more slow-motion jogs, backpedals and slides), stances and dribbling in place are livelier, the man with the ball sizes up his defender with quick moves instead of a slow sway, and shooters spaced around the arc slide to open spots when the ball is driven.",
	},
	{
		n: 309,
		date: "2026-11-13",
		text: "3D: on a poster dunk, the defender being dunked on now goes up right where he set himself under the rim, instead of sometimes sliding a step or two away before he jumps.",
	},
	{
		n: 308,
		date: "2026-11-13",
		text: "The draft walk-outs, the headlines that play and the League Logo setting are only on the new interface for now (Global Settings > Interface > New). The classic interface is back to how it was.",
	},
	{
		n: 307,
		date: "2026-11-13",
		text: "New interface: draft picks walk out in the league home's headlines. A story about a pick now plays his walk to center court under the spotlight, in his new team's cap, right in the headline - no button to press.",
	},
	{
		n: 306,
		date: "2026-11-13",
		text: "New interface: every pick on Draft History has a play button now. Press it to watch the player walk out to center court under a spotlight, in a suit and his new team's cap, with his name and pick on screen. Players with a photo for a face don't have one yet.",
	},
	{
		n: 305,
		date: "2026-11-13",
		text: "New interface: the league home's headlines now play. The top stories scroll by on their own, and a story about a game with a saved replay (a game winner, a big stat night) shows the moment itself on the 3D court, right in the headline. Games with a replay also get a play button in Latest Scores for their key plays. Replays are saved when the commissioner turns it on: League Settings > Auto-Save Replays > Feats & game winners (or pick teams).",
	},
	{
		n: 304,
		date: "2026-11-13",
		text: "3D: a defender guarding a jump shooter no longer backs away as he goes up. He holds his ground and gets a hand up, so far more jumpers are properly contested.",
	},
	{
		n: 303,
		date: "2026-11-13",
		text: "Realistic Front Offices: CPU teams now price a player by how he's playing today. Before, a player's price could stay stuck at what it was the first time anyone looked at it that season, until the game was reloaded - so two league mates could see different prices for the same player. Teams' plans (all-in, playoff, retool, rebuild) also no longer get redone early when the game reloads, and after the trade deadline teams know how much of the season is left.",
	},
	{
		n: 302,
		date: "2026-11-13",
		text: "New interface (Global Settings > Interface > New): the league home page now shows your playoff series during the playoffs, where to go next in the offseason, a task when your roster is over the limit or under the minimum, and the team leaders, league leaders, team stats, finances and starting lineup from the old dashboard.",
	},
	{
		n: 301,
		date: "2026-11-13",
		text: "A new look is on the way, one page at a time, with the same menus and buttons as now. Turn it on under Global Settings > Interface > New. First up is the league's home page: your messages and team news, the league's top stories, your next game and form, the latest scores, a two-week calendar, your schedule and the standings. Commissioners can set the league's logo under League Settings > UI, and it shows in the top bar.",
	},
	{
		n: 300,
		date: "2026-11-12",
		text: "3D: players' legs hang loose in the air instead of pointing straight down like a pencil. Knees soften and heels come up on jump shots, dunks, rebounds, blocks and contests, and a jump shooter lands with a deeper bend.",
	},
	{
		n: 299,
		date: "2026-11-12",
		text: 'Trading Block: you can now say what kind of player you want back - a PER of at least, a contract that runs through a season, and a salary of at most - and the offers stick to it. The "What are you looking for?" choices also fit on a phone now.',
	},
	{
		n: 298,
		date: "2026-11-12",
		text: "3D: a heave at the buzzer that nobody rebounds now bounces off the rim like a real ball - on the way it came off, each bounce lower, then rolling to a stop.",
	},
	{
		n: 297,
		date: "2026-11-12",
		text: "Realistic Front Offices: draft picks are priced by what picks really turn into, measured over 1,400 drafted careers. Today's earlier change left firsts after the top few and all seconds worth about nothing to CPU teams, so they'd throw several in just to move up a spot. Now a late first or a second is a small but real asset: moving up one spot costs about a second, and a pile of picks has to add up to the pick you want.",
	},
	{
		n: 296,
		date: "2026-11-12",
		text: "3D camera zoom: zoomed in on a half-court play, the camera now keeps the basket in the picture along with the ball, instead of letting it slide off the edge.",
	},
	{
		n: 295,
		date: "2026-11-12",
		text: "3D games: a camera zoom. Tap the gear beside the 3D controls and drag Camera zoom, up to 2.5x. Zoomed in, the players are bigger and the camera follows the play across the floor as well as along it. It is saved on your device, and 1x is the camera as it always was.",
	},
	{
		n: 294,
		date: "2026-11-12",
		text: "Realistic Front Offices: CPU teams without a real shot at the title no longer spend their future to be a little better this year. A playoff team that isn't a true contender won't trade young players and picks for an aging star - a young team waits until it's within striking distance - so the old stars go to the real contenders.",
	},
	{
		n: 293,
		date: "2026-11-12",
		text: "Realistic Front Offices: young players are valued by what the game shows their potential to be, not by a long-shot chance of far more. A raw teenager is no longer worth more than a better young player with higher potential, so CPU teams stop trading good young players for lottery tickets. Draft picks are worth less than before as a result - about a rotation player for a typical first.",
	},
	{
		n: 292,
		date: "2026-11-12",
		text: "3D: every device now plays out exactly the same game - the shot chart, the clips and the 3D match on every phone and computer, for everyone in the league. Games simmed before this update can still be a little off.",
	},
	{
		n: 291,
		date: "2026-11-12",
		text: "Realistic Front Offices: when a CPU team trades players away to clear cap room for a free agent, it no longer overpays. The team taking the salary gets only the picks it actually needs to take it - one contender had thrown in two first-round picks to clear $5.5M - and a team only clears room for a free agent who's worth more to it than what it gives up.",
	},
	{
		n: 290,
		date: "2026-11-12",
		text: "Realistic Front Offices: CPU teams now trade in the offseason too - on draft night, after the draft, during re-signings and in the preseason, not just during the season and free agency.",
	},
	{
		n: 289,
		date: "2026-11-12",
		text: "Realistic Front Offices: a CPU team that falls out of the playoff race now stops buying for this season - more than about 4 games behind the last play-in spot in its conference at the deadline, it sells its veterans instead. Teams also rethink their plans earlier, so one that slumps can still sell before the deadline.",
	},
	{
		n: 288,
		date: "2026-11-12",
		text: 'Realistic Front Offices: "What would make this work" and Trade Proposals ask for less. Once a deal works, they drop anything of yours the other team would still say yes without - one ask was eight players for a prospect when two of them carried the deal.',
	},
	{
		n: 287,
		date: "2026-11-12",
		text: "Realistic Front Offices: CPU teams no longer undervalue their young players on rookie deals. A losing team counted on losing a prospect when his rookie deal ran out - but he becomes a restricted free agent it can match, so it now counts on keeping him and won't trade him away cheaply.",
	},
	{
		n: 286,
		date: "2026-11-12",
		text: "Realistic Front Offices: draft picks in future drafts are priced sensibly now. A second-round pick a few years out was worth almost a third of a first to a rebuilding team, so CPU teams handed over real players for far-off seconds - a second is now worth about what one this year is, which is very little. A first a few years away is worth a bit less than one this year for the wait, instead of more.",
	},
	{
		n: 285,
		date: "2026-11-12",
		text: "Realistic Front Offices: CPU teams now pay market prices to each other too. When a team goes after a player, every other team that wants him gets to bid, and the one that would pay most gets him - paying just enough to beat the next best offer. If nobody else bids, the two teams meet in the middle instead of the seller taking the least it would accept. So a bad team's veterans go to whichever contender pays most, not to whoever asks first - the same price you have to beat when you trade for them.",
	},
	{
		n: 284,
		date: "2026-11-12",
		text: "Realistic Front Offices fix: a bad team no longer gives away young players for next to nothing just to lose more games. A better draft pick now only makes up for the games a player would win it this season, so a tanking team keeps its young core unless someone pays for it.",
	},
	{
		n: 283,
		date: "2026-11-12",
		text: "Realistic Front Offices: the CPU trade market now runs all season. Every team shops, more and more often as the deadline nears, and teams are pickier early in the season - a deal has to be clearly good for them then, and only has to be fair on deadline day. When a team gets an offer for a player, the other interested teams bid too and the best offer wins. Prices know the calendar: a contender pays more for help in a playoff race, an expiring contract is worth less to a team that won't use it this season, a long injury counts for the games it costs, and a bad team counts how much better its own pick gets when it sells. A CPU team never trades you a player for less than any other team would really give for him.",
	},
	{
		n: 282,
		date: "2026-11-12",
		text: "Realistic Front Offices: trades now run on the normal game's trade engine, made smarter. Players are priced by what they'll be worth in each coming season, so aging stars cost more than before and raw high-potential kids less. Every CPU team has a plan - all-in, playoff team, retooling or rebuilding - and pays for the seasons it cares about: a contender won't swap a starter for a teenager who won't help for years, and a rebuilder sells its veterans for picks and young players. No team sells a player for less than another team would pay for him. \"What would make this work\" no longer offers more players than your roster has room for, and the News Feed has a new Front Office section with the moves and rumors around the league. Free agency is unchanged.",
	},
	{
		n: 281,
		date: "2026-11-11",
		text: 'Game recaps are rewritten to read as the story of the game instead of a list of numbers: one opening sentence with the result and what made the game, then how it went - who led, when it turned, how it finished - then who did it for each side and why the other side lost. Sentences repeat far less from one game to the next. Games played from now on also say whose quarter or run it was ("scored 14 of his 31 in the fourth").',
	},
	{
		n: 280,
		date: "2026-11-11",
		text: 'Realistic Front Offices: "What would make this work" no longer asks for players or picks you\'ve excluded from the trade.',
	},
	{
		n: 279,
		date: "2026-11-11",
		text: 'Realistic Front Offices: the trading block, "What would make this work" and Trade Proposals now work just like the normal game\'s - a team keeps adding its own players and picks until the deal is only just worth it to it, its best offer, and "What would make this work" evens a deal up when you\'re overpaying - only the teams judge every deal with the mode\'s far smarter read. Trading block bids are no longer held to three assets: put a star up and nearly every team bids, often five firsts or a package of young players.',
	},
	{
		n: 278,
		date: "2026-11-11",
		text: "Realistic Front Offices: put a star on the trading block and nearly every team now makes an offer. Before, only teams with top draft picks could - a bid had to be worth a third of what the old trade values put on him, and those value a star far beyond any three picks or players, even though almost every team wanted him.",
		quiet: true,
	},
	{
		n: 277,
		date: "2026-11-11",
		text: "Realistic Front Offices: free agency's five stages are now just Phase 1 to Phase 5. And the mode's pages look like the rest of the game again - plain text and tables instead of colored labels: your cap space, the free agency phase, your offers and each phase's signings on Free Agents, contract notes on Team Finances and player pages.",
	},
	{
		n: 276,
		date: "2026-11-11",
		text: "Realistic Front Offices: free agents still unsigned at training camp now take the best offer they have instead of holding out into the season. Once the season starts, teams can rarely offer more than the minimum, so waiting got them nothing - before, some good players turned down every camp offer and ended up signing for the minimum.",
	},
	{
		n: 275,
		date: "2026-11-11",
		text: "3D games on phones: a phone that can draw 60 frames a second with a little room to spare keeps 60 again instead of being held to 30 - only one working flat out drops to 30.",
	},
	{
		n: 274,
		date: "2026-11-11",
		text: "3D games: fixed two more spots where a player seemed to jump - a post defender no longer darts back through the man he's guarding as he goes up, and a defender contesting a shot no longer changes direction in mid-air.",
	},
	{
		n: 273,
		date: "2026-11-11",
		text: "Realistic Front Offices: free agents' asking prices now follow the market. There's no set amount they drop by each stage any more - each stage a player's price moves toward what teams would actually pay him, so it falls as teams use up their cap room. At training camp a team can also offer less than he asks, and he may take it rather than wait into the season. And CPU teams now clear cap room for a free agent when it's worth it to them: they trade players (and a pick if they have to) to a team with room - but only once he takes their offer.",
	},
	{
		n: 272,
		date: "2026-11-11",
		text: "3D games on phones: a phone that has to work flat out to draw 60 frames a second now draws a steady 30 instead, so it doesn't overheat and dim its screen.",
	},
	{
		n: 271,
		date: "2026-11-11",
		text: "The Highlights section is gone from the live game page and the box score page.",
	},
	{
		n: 270,
		date: "2026-11-11",
		text: "3D games on phones: a phone that can't keep up with the full-detail court now draws it a bit coarser instead of stuttering along at under 20 frames a second.",
	},
	{
		n: 269,
		date: "2026-11-11",
		text: "Realistic Front Offices: players really don't like team options now. A team option makes an offer worth about 15% less to a player (it was 5%), so it cuts his chance of taking it a lot - an offer he'd take 70% of the time drops to under 10% with one, unless you pay more. Player options are unchanged.",
	},
	{
		n: 268,
		date: "2026-11-11",
		text: "Realistic Front Offices: the Contract Rules page (Team menu) opens on a new How it works tab that explains every part of the contract rules in plain words with your league's numbers - the cap, luxury tax and hard cap, max and minimum contracts, raises and options, each way to sign a player, re-signing, restricted free agents and offer sheets, each free agency stage, and how a free agent chooses.",
	},
	{
		n: 267,
		date: "2026-11-11",
		text: "Realistic Front Offices: simpler contract rules, closer to regular BBGM. Free agency still runs in stages, but now there's one max contract for everyone, you re-sign your own players in the Re-sign Players phase (once free agency starts they're open to everyone - except restricted players, whose team can still match), and a team over the cap gets one mid-level signing a summer. Gone: cap holds and the Renounce button, the taxpayer mid-level and the apron, insults, and the special contract-length limits. The hard cap, raises and options, and restricted free agency stay. In multiplayer, a team now gets a notification when its restricted free agent signs an offer sheet, and Submit on Re-sign Players, team options and Match wait while a league-mate is simming, like offers do.",
	},
	{
		n: 266,
		date: "2026-11-11",
		text: "Clone league has a new option, Clone without box scores: the copy has everything but the box scores and saved replays, so it's smaller and quicker to make.",
	},
	{
		n: 265,
		date: "2026-11-11",
		text: "Game flow and win probability charts: tap or click a spot and it stays picked - no more holding it down. Tap the right end of the chart to go back to the final score.",
	},
	{
		n: 264,
		date: "2026-11-11",
		text: "3D games: players running in late to catch a pass, box out or contest a shot now slow into it instead of stopping dead the moment it starts, and a defender sliding in to poke at the ball arrives already facing his man.",
	},
	{
		n: 263,
		date: "2026-11-11",
		text: "3D games: another big batch of animations. Ball handlers now have their own versions of the crossover (sold harder), between-the-legs (lower), behind-the-back (wrapped tighter), in-and-out, spin and euro step, and some step back with the ball swung low. Passes finish with a snap. There are floaters with a leg kick, sky hooks, dunks with a knee up, swatted blocks and charges taken with arms crossed, and defenders off the ball spread their arms wide. Players throw their hands up after fouling or slap their own arm to argue a call. New celebrations: a finger to the lips, ice in the veins, too small, raise the roof, a jersey tug and night-night. At dead balls players hike their shorts, wipe the soles of their shoes and walk with their hands on their hips.",
	},
	{
		n: 262,
		date: "2026-11-11",
		text: "3D games: fixed players looking like they jump or teleport. A player's legs could snap into a new stance in a single frame - mostly as he pulled up to a stop or came round a corner - and now his foot comes down and his hips turn back under him smoothly.",
	},
	{
		n: 261,
		date: "2026-11-11",
		text: 'Realistic Front Offices: free agency fixes. A free agent now signs on his decision day if he has an offer at his asking price, and at training camp he takes the best offer at or above his minimum instead of sitting out the season - in testing, a league\'s best free agent went unsigned into the season. Asking prices no longer climb past what a player asked when free agency opened, "to beat" only counts offers from teams that can still sign him, CPU teams now look at young prospects too, and from camp on a player signs for less than his opening ask only on a one-year deal. Contract lengths now follow the rules for everyone: 5 years with Bird rights, 4 with cap room or the mid-level, 2 with the taxpayer mid-level or a minimum deal.',
	},
	{
		n: 260,
		date: "2026-11-10",
		text: "3D games: each shooter now has his own guide hand after a jumper or free throw - kept up a beat, dropped straight to his side, or both hands held up through the landing. Some one-hand dunkers fling the free arm up, players off the ball wave for it or point teammates where to go, some thank the passer with both hands, and at dead balls players now and then stretch or shake their arms loose.",
	},
	{
		n: 259,
		date: "2026-11-10",
		text: "3D games: more ways for players to be themselves. Hop-step layups and a deep-dip free throw stroke; rebounds kept high overhead and two-handed blocks; new celebrations (a fist pump, arms spread wide, both arms up to the sky); a hand on the head or bent over with hands on knees after a blown chance; each player's own way of posting up and of waiting on the lane at the line; and off-ball defenders who deny the pass or slap the floor.",
	},
	{
		n: 258,
		date: "2026-11-10",
		text: "Realistic Front Offices: team options are now yours to decide. A contract you gave a team option shows up on the Re-sign Players page the summer before its last season - Pick up, or Decline and he joins your players to re-sign. Any you leave are picked up when free agency opens.",
	},
	{
		n: 257,
		date: "2026-11-10",
		text: "3D games: lots of new animations. Ball handlers sizing up their man now mix in between-the-legs and behind-the-back combos, rocker steps and shoulder shakes, and cross the ball over into the hand on the side they cut to. You'll also see no-look passes, double-clutch layups, pump dunks and one-legged fadeaways, and each player now has his own way of contesting shots, boxing out, setting screens, reaching for steals and arguing calls.",
	},
	{
		n: 256,
		date: "2026-11-10",
		text: "Realistic Front Offices: re-signing is one shot per player. Set your offer, see his chance of taking it, and press Submit - he signs or heads to free agency right then, with no second try (offers you don't submit are decided when free agency opens). Every re-signing decision now goes in the transaction log on the player's and the team's pages, refusals too, with the offer and the odds.",
	},
	{
		n: 255,
		date: "2026-11-10",
		text: "Realistic Front Offices: a new free agency and NBA-style contract rules, starting with each league's next offseason. Free agency now runs in 5 stages instead of 30 days - Negotiation window, Decision day 1 (the best free agents decide), Decision day 2, Open market, Training camp - and on a decision day everyone sees the offer to beat. Teams over the cap keep their own players with Bird rights and get one mid-level exception a summer; there's an apron and a hard cap; max contracts depend on years in the league; offers can have raises and player or team options; and players coming off rookie deals are restricted (their team can match). Re-signing stays in the Re-sign Players phase, and a team keeps its Bird rights into free agency. The new Contract Rules page (Team menu) has your league's numbers, every team's cap status and every signing.",
	},
	{
		n: 254,
		date: "2026-11-10",
		text: "3D games: defenders off the ball now shift with the ball. When the man with it works his defender, the help side slides over with him instead of standing still.",
	},
	{
		n: 253,
		date: "2026-11-10",
		text: "3D games: players now move like players instead of gliding from spot to spot. The man with the ball works his defender with jabs, crossovers and hesitations, and the defender answers a beat late; players off the ball step to get open and relocate around the three-point line; cuts are planted and stops are crisp. A 3D game takes a few seconds longer to get ready to watch.",
	},
	{
		n: 252,
		date: "2026-11-10",
		text: "Contracts now keep their whole history: a player's Salaries table shows which team paid each season, including a team still paying a player it released, and the first load of each league converts it (a big league can take a moment). In a shared league, everyone should reload to update before the next sim.",
	},
	{
		n: 251,
		date: "2026-11-10",
		text: "3D games: ball handlers move with the ball more - no more pulling up dead between dribbling from one spot to the next, and when a player works his man with dribble moves where he stands, his weight goes with the ball instead of standing planted.",
	},
	{
		n: 250,
		date: "2026-11-10",
		text: "Contract offers with Realistic Front Offices: paying a player more than he asks now raises your odds less than before, and offering less than he asks lowers them much more. Odds at his asking price are the same.",
	},
	{
		n: 249,
		date: "2026-11-10",
		text: "3D games: defenders now step into a player crashing the glass and box him out before the ball is off the rim. And a shooter fouled hard - going up at the rim, or by a closeout landing under him on a jumper - is sometimes knocked to the floor: the man who fouled him steps off, and a teammate comes over to pull him up before he goes to the line.",
	},
	{
		n: 248,
		date: "2026-11-10",
		text: "Realistic Front Offices: faster sims - CPU teams spend about 60% less time looking for trades each day, so a season with the mode on goes noticeably quicker. In test leagues teams did as well as before.",
	},
	{
		n: 247,
		date: "2026-11-09",
		text: "3D games on phones: the picture could drop to a blocky, low-detail size and stay there whenever the game was running at 30 frames a second (as phones often do, always in Low Power Mode). It now stays as sharp as the phone can draw in time.",
	},
	{
		n: 246,
		date: "2026-11-09",
		text: "Realistic Front Offices: CPU teams trading with each other now follow the same draft rule as with you - no giving up an earlier pick for later ones in the same draft unless the rest of the deal pays for it. In test leagues teams playing by it won more titles.",
	},
	{
		n: 245,
		date: "2026-11-09",
		text: "3D games: uniforms hang like cloth - folds fall down the jersey and gather at the waist, and the shorts hang in folds toward the hem - and skin has more to it: shadow in the creases between muscles, darker elbows and knees, and the neck shaded under the jaw. Best seen in replays and close-ups.",
	},
	{
		n: 244,
		date: "2026-11-09",
		text: "3D games: players wear proper basketball shoes - high-tops with a laced, sloped instep and a lower toe, instead of a rounded slipper - their arms and legs read as one limb rather than muscles laid on top, and their wrists are as wide as a wrist is.",
	},
	{
		n: 243,
		date: "2026-11-09",
		text: "Watching a replay no longer uploads anything to the league. (Since the shot chart update, re-watching a game in 3D could send that game's whole play-by-play back up to the cloud.)",
	},
	{
		n: 242,
		date: "2026-11-09",
		text: "3D games: players' legs are shaped like legs - the thigh runs into the knee and the calf swells below it, instead of two rods with a ball between them - and their shorts hang looser.",
	},
	{
		n: 241,
		date: "2026-11-09",
		text: "3D games: the new player bodies were too bulky - shoulders, arms, necks and ankles are now sized to real measurements, so players look like athletes rather than bodybuilders. Also fixed: hands not quite meeting when one player helps another up off the floor.",
	},
	{
		n: 240,
		date: "2026-11-09",
		text: "3D games: a player running through a turn - a cut, a curl, coming round a screen - now leans into it, the harder the turn the further, instead of running it bolt upright.",
	},
	{
		n: 239,
		date: "2026-11-09",
		text: "3D games: players have new bodies - smaller heads, muscle on their arms and legs, and fuller lighting. And each player's build is now his own: his listed height and weight set his size, his strength rating says how much of it is muscle (a strong player is wider across the shoulders with thicker arms and a trim waist; a weak, heavy one carries it round his middle), and good jumpers and runners are leaner in the leg and waist.",
	},
	{
		n: 238,
		date: "2026-11-09",
		text: "3D games: players are now drawn by your device's graphics card when that is faster (the game checks for itself, and keeps the old way where it isn't). They look the same as before - games should just run smoother, with fewer hitches at replays and camera cuts.",
	},
	{
		n: 237,
		date: "2026-11-09",
		text: "3D games: with a second or so left in a quarter after a basket, a free throw or the ball going out, the ball is now inbounded before the horn - often with a heave just too late - instead of the horn going with the ball on the floor. And a team running out the clock at the end of a game it has won dribbles it out with the defense standing off.",
	},
	{
		n: 236,
		date: "2026-11-09",
		text: "3D games: a missed shot is now set up the way that player's made shots are - off the dribble or off a pass - so corner threes no longer miss far more often than threes from above the break; and a player crashing the glass now meets a box-out more often.",
	},
	{
		n: 235,
		date: "2026-11-09",
		text: "Realistic Front Offices: CPU teams count money spent past the cap as a little cheaper than before, so bad teams use their cap room instead of sitting on it. In test leagues they bottomed out about half as often and won more titles. And a CPU team no longer takes your later pick in the same draft for its earlier one (picks 30 and 58 for 15) unless the rest of the deal pays for it.",
	},
	{
		n: 234,
		date: "2026-11-09",
		text: "Shot chart: tapping a shot now plays it from the spot shown on the chart, and a game's chart on its box score is updated each time you watch it in 3D, so the dots match where the shots were taken.",
	},
	{
		n: 233,
		date: "2026-11-09",
		text: "3D games: fewer offensive-foul whistles - moving screens about once a game instead of four or so, and travels as common as charges.",
	},
	{
		n: 232,
		date: "2026-11-09",
		text: "3D games: after missing a shot in close - a layup, a hook, a floater - the shooter now follows it in, fights his man for position or backs out, instead of standing where he landed.",
	},
	{
		n: 231,
		date: "2026-11-09",
		text: "3D games: players out injured now sit on the bench in street clothes (a suit) instead of their uniform, and don't take part in the warm-ups.",
	},
	{
		n: 230,
		date: "2026-11-09",
		text: "3D games: when the ball goes out of bounds, the players nearest it now and then point the way they think it should go.",
	},
	{
		n: 229,
		date: "2026-11-09",
		text: "3D games: a blocked shot now brings the crowd up (the home fans most of all for a home block) and the blocker's bench up off its chairs.",
	},
	{
		n: 228,
		date: "2026-11-09",
		text: "3D games: when the ball is stolen from a player he now and then puts an arm up at the official as if he was fouled, or runs back with his hands on his head.",
	},
	{
		n: 227,
		date: "2026-11-09",
		text: "3D games: after a shooting foul the shooter now and then claps it (he drew it) or has a word with the official, and the man who fouled him sometimes stands with his hands on his hips or on his head.",
	},
	{
		n: 226,
		date: "2026-11-09",
		text: "3D games: after a foul with the ball to be taken out, the official who called it runs over to the scorer's table and reports it before getting back to his spot.",
	},
	{
		n: 225,
		date: "2026-11-09",
		text: "3D games: free throw routines vary much more from player to player - how many bounces and how quick, a backspin flip first or after, a breath before - and each player keeps his own every trip to the line.",
	},
	{
		n: 224,
		date: "2026-11-09",
		text: "3D games: on a substitution an official now waves the man at the scorer's table on, and a player going off on defense points out the man he was guarding for the one taking his place.",
	},
	{
		n: 223,
		date: "2026-11-09",
		text: "3D games: mid-range jumpers now and then come from along the baseline - a corner shooter drifting up for a kick-out, or a ball handler taking it baseline to pull up - not only from the elbows and the top.",
	},
	{
		n: 222,
		date: "2026-11-09",
		text: "3D games: a missed layup or shot in the paint no longer always comes off the front of the rim - now and then it's off the side, or too hard off the glass. And a man backing down in the post has his defender on his back the whole way, giving ground at his pace instead of backing off ahead of him.",
	},
	{
		n: 221,
		date: "2026-11-09",
		text: "3D games: on an and-one jumper, the man who fouls the shooter is right up on him as he lets it go, not a few feet short of him.",
	},
	{
		n: 220,
		date: "2026-11-09",
		text: "3D games: as a defensive rebound comes down, only the nearest man of the other team swipes at it now - the rest still crowd in but keep their hands to themselves - and the man who goes up with the rebounder does so less often, more for a good rebounder.",
	},
	{
		n: 219,
		date: "2026-11-09",
		text: "3D games, defensive rebounds: a good rebounder now and then rips one down with one hand, the other coming in to it on the way down; the man who comes down with a board mostly throws the outlet up over his head (bigs more than guards); and with a man right on him he turns a shoulder into him before he throws it. A pass thrown over the top is caught up high and a bounce pass down low, and after a three the passer now and then points back at the shooter while the man who was guarding him puts his hands on his head.",
	},
	{
		n: 218,
		date: "2026-11-09",
		text: "Multiplayer: when a league-mate is simming the game between your two teams, Watch on it (on the schedule, or anywhere else) now joins their live game in step with them, instead of starting your own copy of it at your own pace. Sim is turned down for that game while it's live.",
	},
	{
		n: 217,
		date: "2026-11-08",
		text: '3D playoff games: the score bug has a strip across its top with the round, which game of the series it is and how the series stands going into it ("1st round · Game 4 · BOS leads 2-1"). The Series section says "wins" once a team has taken the series.',
	},
	{
		n: 216,
		date: "2026-11-08",
		text: "3D highlights: a play opened on its own now starts as the play does - the clock at its time instead of running down from the start of the quarter, and both benches and coaches already in their places instead of walking back from the break.",
	},
	{
		n: 215,
		date: "2026-11-08",
		text: 'Game recaps read more like a writer\'s: "tied at 78 going into the fourth" instead of "78-78", "trailed by a point" instead of "were 1 down", "They" instead of a team\'s name three sentences running, and no "went in front for good in the third" after a comeback that became a rout.',
	},
	{
		n: 214,
		date: "2026-11-08",
		text: 'Player Stats for one playoff series ("R1 vs DET"): its advanced stats - BPM, win shares, PER - are now measured against the whole playoffs, the same as the Playoffs view, so with only the first round played the two match.',
	},
	{
		n: 213,
		date: "2026-11-08",
		text: "3D arena: the scorer's table is now a lit LED board running sponsor ads, as are the boards round the floor and the panels on the basket stanchions - made-up sponsors, or your own (the team court editor has a new Arena ads section: words, colors or a picture). Photographers sit in a row along each baseline, and the bench chairs have towels over them.",
	},
	{
		n: 212,
		date: "2026-11-08",
		text: "Realistic Front Offices: CPU teams treat money as twice as dear as before, so they pay less for middling free agents and run up far less luxury tax without a title to show for it. In tests they won more titles and playoff rounds, though a little less in the first season.",
	},
	{
		n: 211,
		date: "2026-11-08",
		text: "3D games: on a missed shot, defenders in close with a man right on their back turn and box him out as the ball comes off the rim, and he fights them for it.",
	},
	{
		n: 210,
		date: "2026-11-08",
		text: "3D games: when a team fouls on purpose late to stop the clock, the man they go after is the one who goes to the line - the ball gets to him first - not whoever was bringing it up.",
	},
	{
		n: 209,
		date: "2026-11-08",
		text: "A playoff game's page shows the playoff bracket instead of the standings - every round's series and wins as they stood at that game.",
	},
	{
		n: 208,
		date: "2026-11-08",
		text: "Multiplayer: your own game's Watch and Sim buttons no longer grey out while a league-mate's live game is on (\"Live game in progress\" up top). When they are greyed out for a real reason - the scheduled sim is about to run - tapping one tells you why.",
	},
	{
		n: 207,
		date: "2026-11-08",
		text: 'Live game on phones: the "On the Court" heading is gone - the score by quarter and the players on the floor sit straight under the tabs.',
	},
	{
		n: 206,
		date: "2026-11-08",
		text: "3D games: while a jumper is in the air everybody plays it - defenders turn and sink toward the glass, and the men going in for the rebound or getting back set off as they read the shot instead of standing still until it hits the rim. And the shooter no longer stands frozen where he landed: most back off a few steps still holding the follow-through, and a big sometimes follows his shot in.",
	},
	{
		n: 205,
		date: "2026-11-08",
		text: "3D games: a defender closing out late on a shooter pulls up once the shot is away, instead of still chop-stepping in at him a second after it - and one still sprinting at him as it goes up sometimes leaps and flies on past. Also fixed: a defender pushed through a screener, a post-up with nobody guarding it, and coaches snapping between poses.",
	},
	{
		n: 204,
		date: "2026-11-08",
		text: "3D games: a good passer now and then swings the ball on with one hand straight off his catch, instead of always a two-handed chest pass.",
	},
	{
		n: 203,
		date: "2026-11-08",
		text: "3D games: a shooter getting to his spot just as a catch-and-shoot pass comes opens up to the rim on his last steps, instead of swinging right round after he catches it - and coming in across the floor he carries on into the catch rather than stopping to wait for it.",
	},
	{
		n: 202,
		date: "2026-11-07",
		text: "3D games: a man called for traveling on a drive along the baseline takes his extra steps facing where he is going, instead of jogging sideways and backward, and a run bent round another man no longer darts round him in a blink.",
	},
	{
		n: 201,
		date: "2026-11-07",
		text: "3D games: far fewer players slamming to a stop or bursting off from nothing. A defender chasing his man into the corner slows into it instead of stopping dead on the sideline, the long step through to the rim off a post move pushes off like a real step, a hard dribble at a man builds up, and a defender stepping aside for a teammate never steps into a shooter going up at the rim.",
	},
	{
		n: 200,
		date: "2026-11-06",
		text: "Live gamecast on a phone: the players on the court are up top under the tabs, so the plays coming in early in a game no longer push them down out of sight. And their line reads points, rebounds, assists, then field goals.",
	},
	{
		n: 199,
		date: "2026-11-06",
		text: "3D games: a cutter who catches the ball on his way to the rim takes it in stride into his dunk or layup instead of stopping dead to catch it, and a man trailing the play up the floor gets going and pulls up like a runner instead of starting and stopping at full speed.",
	},
	{
		n: 198,
		date: "2026-11-06",
		text: "Live gamecast: the play, pause and speed controls sit up in the top corner of the court, clear of the score bug. And on any shot chart, click a shot to watch it in 3D right there in its popup.",
	},
	{
		n: 197,
		date: "2026-11-06",
		text: "Realistic Front Offices: CPU teams no longer give up picks just to get rid of a cheap player they could simply release. In tests this won as many titles and more playoff rounds, with fewer bottom-of-the-league seasons.",
	},
	{
		n: 196,
		date: "2026-11-06",
		text: 'Game recaps, round two: numbers the way a wire story prints them (nine in words, 11 in figures, "No. 7" seeds in playoff headlines), fewer lines about how many lead changes there were or who was still out hurt, and more ways of saying a player beat his scoring average.',
	},
	{
		n: 195,
		date: "2026-11-06",
		text: "Live gamecast: the five on the court for each team are listed point guard to center, the way the depth chart lines them up.",
	},
	{
		n: 194,
		date: "2026-11-06",
		text: "Live gamecast: the players on the court beside the game no longer show skill badges, so their names show in full.",
	},
	{
		n: 193,
		date: "2026-11-06",
		text: 'Game recaps read more like a sportswriter wrote them: close games go straight to how they were decided instead of always giving the halftime score, and stock lines like "in a losing cause", "more than doubled his average" and bracketed double-doubles turn up far less. Plainer verbs, runs told more than one way, and wire-style lists.',
	},
	{
		n: 192,
		date: "2026-11-06",
		text: "Box scores and the live gamecast: every play in the play-by-play opens with its down arrow and plays right there in 3D, with the score and fouls as they were. Point at a shot on the shot chart to see who took it, from how far, when and the score. And a finished game's highlights show its biggest plays in the order they happened, not just the last few.",
	},
	{
		n: 191,
		date: "2026-11-06",
		text: "Live gamecast: the players on the court beside the game show their skill badges and open the ratings and stats popup, with game score and minutes added.",
	},
	{
		n: 190,
		date: "2026-11-06",
		text: "Highlights on a box score and in the live gamecast: tap the down arrow on one and it plays right there in 3D under its row, in a second or so - no trip over to the replay.",
	},
	{
		n: 189,
		date: "2026-11-06",
		text: "3D games: a player stepping aside on his way - into the way of a pass, off another man, to the side of a shot - eases over like a real step instead of jerking a couple of feet over and back in a blink.",
	},
	{
		n: 188,
		date: "2026-11-06",
		text: "Realistic Front Offices: CPU teams under the minimum payroll no longer treat future salary as free, so they stop paying bench veterans two or three times their asking price for years and keep their room for better players. In tests the teams that did this won more titles.",
	},
	{
		n: 187,
		date: "2026-11-06",
		text: "3D games: a reverse layup carries under the rim to the far side at a believable pace instead of jumping across in the last instant before he leaves the floor. A loose ball on the floor is picked up when the man gets to it, never pulled up into his hands from feet away, and a hand up at a jump shot is always a step to the side, so the shot stays in sight.",
	},
	{
		n: 186,
		date: "2026-11-06",
		text: "3D games: a man backing his defender down in the post has the defender give ground step for step. A heave at the buzzer after the ball goes out of bounds goes up before the horn - the clock no longer starts when the ball is handed to the man taking it out. And a run of small fixes: a spot-up shooter on the wing waits turned to the rim, nobody runs back through a shooter or a man who just got the ball, and a teammate coming to help up a man who took a charge doesn't walk into the man who ran into him.",
	},
	{
		n: 185,
		date: "2026-11-06",
		text: "Realistic Front Offices: CPU teams no longer re-sign or play players they could replace with a minimum free agent, and let an expiring player go when his salary buys more as cap room. Fewer pointless cuts and signings at the end of benches, and in tests the teams that did this won more.",
	},
	{
		n: 184,
		date: "2026-11-06",
		text: "3D games: a missed jumper misses like a real one - off the front of the rim, long off the back, off the side, in and out, now and then off the glass or an air ball - by how good a shooter he is, how far out, and where the rebound goes. The ball off a dunk drops through the net away from the dunker instead of bouncing up through his legs. And a high flier puts on a show at the rim about as often as his ratings say, a great shooter pulls up from way out now and then, instead of either depending on a run of luck.",
	},
	{
		n: 183,
		date: "2026-11-06",
		text: "3D games: a man sent in after a rebound coming off the rim gets there to take it, and a loose ball never flies the last few feet into a man's hands in a blink.",
	},
	{
		n: 182,
		date: "2026-11-06",
		text: "Tabbed layout: in a live game, the Box Score tab shows the box score a quarter at a time too - the whole game, or any quarter so far.",
	},
	{
		n: 181,
		date: "2026-11-06",
		text: "Tabbed layout: a shot chart - every shot right where the 3D court had it taken, made or missed, for both teams or one. On a box score it shows for games watched in 3D from now on (it is kept with the saved replay, a few kilobytes a game).",
	},
	{
		n: 180,
		date: "2026-11-06",
		text: 'Tabbed layout: plays read the way a broadcast lists them - "Devin Booker misses three point jumper", "Wendell Carter Jr. makes layup (Franz Wagner assists)". In a live game, tap a play to see it again on the court. On a box score whose replay is saved: a Play-by-Play tab and the game\'s highlights, where tapping any play opens the replay right at it in 3D, and the box score a quarter at a time.',
	},
	{
		n: 179,
		date: "2026-11-06",
		text: "Tabbed layout: the box score's score line fits on one row on a phone, with the score by quarter in the middle. New Win Probability and Game Flow charts. Game leaders take less room. The line shows each side's spread, chance to win and whether it covered. Season series games link to their box scores, the standings show both teams' conferences as they stood that day, and each team's recent games are listed.",
	},
	{
		n: 178,
		date: "2026-11-06",
		text: "3D games: a few rare glitches fixed. The ball no longer flies the last few feet to a rebounder in a blink, nobody fights for rebounding position against nobody, a defender running past a shooter contests from beside him instead of hiding the shot from the camera, and after the final buzzer the picture goes straight from the interview to the last look round the arena.",
	},
	{
		n: 177,
		date: "2026-11-05",
		text: "With the tabbed layout turned on, a game's box score page is laid out as a game recap too: the score across the top, then Recap, Box Score, Team Stats and Game Flow tabs. The Recap tab has the game leaders and team stats, the story of the game with how it went, and the line, the season series, the standings and the team's games.",
	},
	{
		n: 176,
		date: "2026-11-05",
		text: "The tabbed live game layout has a Highlights section: the game's dunks, threes and blocks so far, each with a Replay button that shows it again on the 3D court before going back to the game.",
	},
	{
		n: 175,
		date: "2026-11-05",
		text: "New, to try: a tabbed layout for live games, like a sports app's gamecast. The court with the score by quarter and who's on the floor beside it, the latest play right under the picture, then Gamecast, Box Score, Play-by-Play, Team Stats and Game Flow tabs. Turn it on with \"Tabbed layout\" at the foot of the live game page, or in Global Settings.",
	},
	{
		n: 174,
		date: "2026-11-05",
		text: "Fixed: in 3D games, a player off the ball who drifted over to keep his spacing could jump back across the floor in an instant for his next run. He now only drifts when he has time to get back.",
	},
	{
		n: 173,
		date: "2026-11-05",
		text: "3D games: a defender sliding with his man no longer spins his whole body round on his planted foot when a pass whips past him - his head goes to the ball and his body follows more slowly.",
	},
	{
		n: 172,
		date: "2026-11-04",
		text: "Fixed: a player whose photo was turned into a face no longer shows broken pictures for his past seasons in his career gallery - every season shows his face. Any player picture that fails to load now falls back to the face too.",
	},
	{
		n: 171,
		date: "2026-11-04",
		text: "3D games: free throws are shown from the normal court camera. The close-up from under the basket is gone.",
	},
	{
		n: 170,
		date: "2026-11-04",
		text: "3D games: a point guard who's about to have a pass stolen no longer stands alone dribbling in his own backcourt for seconds and then throws it the length of the floor to a defender. He brings it up first, and the pass is picked off up the floor.",
	},
	{
		n: 169,
		date: "2026-11-04",
		text: "3D games: defenders closing out on a shooter no longer dart the last few feet faster than anyone can run. They get only as far as they really could, so a late closeout looks late.",
	},
	{
		n: 168,
		date: "2026-11-04",
		text: "3D games: a shooter waiting for a pass he'll shoot right away now stands with his feet already turned toward the rim, instead of facing the passer and spinning round after the catch.",
	},
	{
		n: 167,
		date: "2026-11-04",
		text: "3D games on slower phones: the players on the court are now redrawn before the bench and the crew, so their running and moves look smoother, and each frame does a little less work.",
	},
	{
		n: 166,
		date: "2026-11-04",
		text: "3D games: players move more like people. Pulling up off the dribble, a player turns toward the rim on his last dribbles instead of stopping and spinning round on the spot. A drop step or up-and-under on the block now really fakes or steps round his man instead of dribbling into him. A help defender stepping up no longer zips across sideways, and legs keep running while a player swipes at the ball or goes up for a block.",
	},
	{
		n: 165,
		date: "2026-11-04",
		text: "3D games: on a fast break that ends in a turnover, the ball handler no longer dribbles all the way to the rim and kicks it back out for no reason first.",
	},
	{
		n: 164,
		date: "2026-11-04",
		text: "Fixed: on a phone, opening More team info on a team page no longer makes the whole page wider than the screen - its stats now wrap onto new lines.",
	},
	{
		n: 163,
		date: "2026-11-04",
		text: "Realistic Front Offices: CPU teams with a full roster stop signing and releasing the same end-of-bench players over and over during the season. A team no longer signs a player it would turn around and cut, and signs at most one player a day when it has no open spot.",
	},
	{
		n: 162,
		date: "2026-11-04",
		text: "3D game: no more open lanes passed up. When a player with the ball pulls up, floats it or passes out with nothing between him and the rim, a help defender now steps into the lane in front of him first and contests the shot - then gets back to his own man. Also fixed a player jumping several feet in a frame after picking up a loose ball, and defenders running backwards at full speed on their way back.",
	},
	{
		n: 161,
		date: "2026-11-03",
		text: "Team pages have a More team info dropdown, like Basketball Reference's: points scored and allowed, SRS, pace, offensive, defensive and net rating and expected record, each with where it ranks in the league, plus attendance and how the playoffs went. It also shows the preseason odds - the title price and the win total, and whether the team went over or under - saved from this season on.",
	},
	{
		n: 160,
		date: "2026-11-03",
		text: "Realistic Front Offices: swapping picks in the same draft makes sense again. A CPU team offered the pick just ahead of its own, straight up for its own, takes it as offered - it no longer asks to be paid a first and a second to move up - and two picks in the same draft no longer each count their full doubt.",
	},
	{
		n: 159,
		date: "2026-11-03",
		text: "Multiplayer: if the game ends up running twice on one device (an older copy still alive in the background), only the newest copy syncs now - the other one stops and asks to be reloaded. A ready-up step that has already run can no longer be run again, and the device in charge of simming can apply a repair file from Multiplayer Sync.",
	},
	{
		n: 158,
		date: "2026-11-03",
		text: "Realistic Front Offices: CPU teams now judge how good each team is with only as much doubt as their forecasts have actually earned, so a team with a real shot at the title pushes harder for it, and a team without one is quicker to build for later.",
	},
	{
		n: 157,
		date: "2026-11-03",
		text: "Realistic Front Offices, COLA leagues: CPU teams now project each team's draft-lottery chances along the path it is likely to take - deep playoff runs and lottery wins cost a team its chances, missing the playoffs builds them up - so a contender values its own future firsts less and a team out of contention values its own more.",
	},
	{
		n: 156,
		date: "2026-11-03",
		text: "Realistic Front Offices: CPU teams now expect their players to miss some games to injuries still to come, not just the ones they have now - so a team built around one star no longer counts on him playing every game, and a deep bench counts for more.",
	},
	{
		n: 155,
		date: "2026-11-03",
		text: "3D game: the bench greets a man coming off. As he gets back to his chair, the teammate sat nearest him on either side gets up, steps out in front of the bench and slaps him a high five, then they all sit back down.",
	},
	{
		n: 154,
		date: "2026-11-03",
		text: "3D game: when a player goes down hurt, his team's athletic trainer jogs out from the end of the bench and gets down beside him until he is up.",
	},
	{
		n: 153,
		date: "2026-11-03",
		text: "3D game: the post-game interview. After the handshakes, the winners' top scorer heads to the near sideline, the sideline reporter comes out to him with her microphone, and the broadcast closes in on the two of them for his interview before its last look round the building.",
	},
	{
		n: 152,
		date: "2026-11-03",
		text: "3D game: a close-up at the free throw line. On most trips to the line the broadcast cuts in close on the shooter from under the basket - his face, the ball in his hands, the crowd soft behind him - through his routine before the first free throw, then back out for the shot.",
	},
	{
		n: 151,
		date: "2026-11-03",
		text: "Player recaps: season and retirement pieces are now written like a beat reporter's - a real angle and lede, the moments that defined the year or the career, no stat-sheet recitals. Retirement headlines are about the player himself, not a count of years and rings, and the retirement piece now knows his best single games.",
	},
	{
		n: 150,
		date: "2026-11-03",
		text: "Coarse Ratings: a retired player's full ratings now show on every page - old team rosters, the Hall of Fame, draft history and the rest - not just his own player page. Tables still sort him in with the tens digit his ratings would show.",
	},
	{
		n: 149,
		date: "2026-11-03",
		text: 'Team History: in multi team mode, the "All seasons / With you as GM" toggle and the GM season marks are gone.',
	},
	{
		n: 148,
		date: "2026-11-03",
		text: "Key plays settings: the close-game boxes can be cleared to type a new number - they used to snap straight back to the old one.",
	},
	{
		n: 147,
		date: "2026-11-03",
		text: "3D game: a player who blows a layup or a dunk that the other team rebounds puts his hands on his head on the way back up the floor; and beaten at the buzzer, one of the losers stands there stunned with his hands on his head.",
	},
	{
		n: 146,
		date: "2026-11-03",
		text: "3D game: coaches call timeout like coaches do - the head coach of the team taking it throws his hands up in a T at the official just before the whistle, then heads for the huddle.",
	},
	{
		n: 145,
		date: "2026-11-03",
		text: "3D game: blocks get the slow-motion replay too. When a block sends the ball out of bounds or play stops right after it, the broadcast shows it again in slow motion from courtside, with both the shooter and the man who sent it back in the picture.",
	},
	{
		n: 144,
		date: "2026-11-03",
		text: "3D game: the home crowd claps. After every home basket the fans in their seats give it a hand, and with a game on the line they clap along with DEFENSE on the boards. And the arena lights now reflect off the floor as streaks running toward the camera instead of round white spots.",
	},
	{
		n: 143,
		date: "2026-11-03",
		text: "3D game: joints that bend like a real body's. A planted foot pivots on the floor as a player turns instead of staying put with his ankle wrung round, arms keep their length going to the hips, the knees or the ball (the forearm used to shrink by a third), a defender reaching for a man beside him reaches out to the side instead of swinging his arm up behind his back, and no wrist, elbow or shoulder bends past where a real one stops.",
	},
	{
		n: 142,
		date: "2026-11-02",
		text: "3D game: clean profiles again. A player turning toward the camera no longer has his face squeezed and slid over the side of his head (it read as his face and profile smeared together); he shows his profile, then his face, never one faded in over the other.",
	},
	{
		n: 141,
		date: "2026-11-02",
		text: "3D game: a more lifelike crowd. Fans in the stands are drawn the right height for the camera (they used to come out short and squat), each row's heads in front of the laps behind it the way raked seats look, not lined up in a grid; they wear what people wear - lots of black, gray, white and navy, open jackets, caps, a third of the house in the home colors - and sit in the shadow of the row in front. No cost to how smoothly the game runs.",
	},
	{
		n: 140,
		date: "2026-11-02",
		text: "Every team the game comes with now has its own home floor, laid out like an NBA floor: its wood, its lane painted in its colors with a trim, a colored border with the city and name on the baselines, its logo at center court and its second logo out on the wings. Customize Court opens on it and can change any of it - and courts can now have a two-tone floor, a lane trim, a filled center circle, your own baseline text and a choice of lettering.",
	},
	{
		n: 139,
		date: "2026-11-02",
		text: "3D game: more lifelike players. Hands are sized like real hands - slimmer palms and fingers, with a thumb muscle at the base - the back of the head is shaded round instead of flat, faces turn properly at three-quarter angles, and the biceps bunch up as the elbow bends.",
	},
	{
		n: 138,
		date: "2026-11-02",
		text: "3D game: a scorer celebrates on his way back down the floor - a fist pump, a three up, a flex - and points at the man who set him up as he runs, instead of standing still for it. He only stops to celebrate on a dead ball, like an and-one or a timeout.",
	},
	{
		n: 137,
		date: "2026-11-02",
		text: "Live game: a settings button next to the Key plays picker sets what the key plays show - a close game shown in full (within how many points, how many minutes left, and whether that comes on top of the length you picked) and what makes the reel (dunks, threes, blocks, steals, and-ones, buzzer beaters, lead changes, big swings, your team first). The close game settings moved here from Global Settings.",
	},
	{
		n: 136,
		date: "2026-11-02",
		text: "Finals: center court now looks like a real finals floor - the championship trophy 27 feet tall with the team logo in front of it, a dozen feet across. On an imported floor picture, the picture's own center logo is painted out for the finals (wood carried in over it, the half-court line drawn on through). The trophy now comes with the game instead of loading from imgur, so it always shows.",
	},
	{
		n: 135,
		date: "2026-11-02",
		text: "Courts: each team's court can now have its own Home opener, Playoffs and Finals versions - pictures laid on the floor for those games, like the Playoffs logo in two spots, swapped for the Finals logo in the Finals. Pick the version under the court editor's preview and place them right there; they're saved in the court's file too. League court decals can also pair diagonally now.",
	},
	{
		n: 134,
		date: "2026-11-02",
		text: "Realistic Front Offices: CPU teams may trade first-round picks in back-to-back years again - they just value them more the fewer they have, and contenders within reach of a title spend them freely. They can also flip a player they just traded for when it clearly pays, like a rebuilding team moving a veteran it took on as salary filler.",
	},
	{
		n: 133,
		date: "2026-11-02",
		text: "3D game: smoother bodies. A player's feet no longer jump as he comes down off a stride into his stance, a reach or swipe at the ball eases onto it instead of the hand snapping there, and arms drawn in against a man ease in and out instead of popping - about 90% fewer sudden hand and foot jumps.",
	},
	{
		n: 132,
		date: "2026-11-02",
		text: "Realistic Front Offices: CPU teams deal less freely. They guard their first-round picks (never two drafts in a row without one), don't flip a player they just traded for, and every trade they make in a season raises the bar for the next.",
	},
	{
		n: 131,
		date: "2026-11-02",
		text: "Latest BBGM updates: a Sign all rookies button on the re-signing page, Team History marks the seasons you were the GM (with an All seasons / With you as GM toggle), award settings let you pick which awards to import, signing errors are handled more gracefully, and football overtime fixes.",
	},
	{
		n: 130,
		date: "2026-11-02",
		text: "3D game: playoff crowds do a color-out - every section in one of the home team's colors, the next section in the other, all the way round (green, white, green in Boston; wine, gold, wine in Cleveland), and no visiting fans' colors in the stands.",
	},
	{
		n: 129,
		date: "2026-11-02",
		text: "Finals: an imported court picture now gets the championship trophy at center court too, with the home logo in front of it - the same finals look as every other court - instead of the trophy going on the scorer's table.",
	},
	{
		n: 128,
		date: "2026-11-02",
		text: "Sportsbook: futures are priced for real now - they count injuries (a star out for the year no longer counts in full), and the title favorite is priced to what actually happens instead of as a long shot that wins twice as often. Win totals are -110 a side, not -135. Bets can't be cancelled once placed. A parlay can't stack picks that depend on each other (moneyline and spread on the same game, a team to win the title and its conference). Ties push, divisions go by the real tiebreakers, props agree with the game's total and spread, and the bet slip tells you when a line has moved or a game has started.",
	},
	{
		n: 127,
		date: "2026-11-02",
		text: "Spreads: a finished game now keeps the spread it had before tipoff, instead of switching to a different number once it's over. And the spread shown before a game is now exactly the one the game is played and graded against - it had been reading the wrong starting five, so it was often a point or two off (more in the playoffs).",
	},
	{
		n: 126,
		date: "2026-11-02",
		text: "3D game: in crunch time a star who scores lets it out - his own roar or chest pound, or a flex - where earlier in the game he'd just get back.",
	},
	{
		n: 125,
		date: "2026-11-02",
		text: "3D game: a good shooter who swings or kicks the ball on doesn't stand and watch - he relocates round the arc to the next open spot, ready for it to come back; and a shooter's shot fake sends his man flying by wide of him, not through him.",
	},
	{
		n: 124,
		date: "2026-11-02",
		text: "3D game: a good shooter open for it calls for the ball with his hand up nearly every time; a poor shooter only now and then.",
	},
	{
		n: 123,
		date: "2026-11-02",
		text: "3D game: after a charge, the teammate coming to pull the man up comes round the far side from the man who ran into him - nobody runs through anybody - and the man who ran into him walks straight off rather than stepping round over the downed man's legs.",
	},
	{
		n: 122,
		date: "2026-11-02",
		text: "Realistic Front Offices: CPU teams now count what losing does to their own players - the worse a team gets, the less its players want to re-sign - so fewer teams gut themselves into 5-win seasons.",
	},
	{
		n: 121,
		date: "2026-11-02",
		text: "3D game: crunch time looks like it - in the last minutes of a close game, the star gets the ball and his teammates clear out so he can go one-on-one.",
	},
	{
		n: 120,
		date: "2026-11-02",
		text: "3D game: with the shot clock all but gone, a star making his own shot goes to the tough one - the step-back, the fadeaway, the side-step - rather than a plain pull-up.",
	},
	{
		n: 119,
		date: "2026-11-02",
		text: "3D game: more extra passes - off a pick-and-roll the ball handler kicks it out to the wing and the wing swings it on to the open man in the corner, and a rolling big who catches the pocket pass kicks it out to the corner himself.",
	},
	{
		n: 118,
		date: "2026-11-02",
		text: "3D game: a star coming off a pick-and-roll switched onto a big takes him on - steps back or crosses him over. A point guard who sees the floor now and then points a teammate to the spot he wants him in.",
	},
	{
		n: 117,
		date: "2026-11-02",
		text: "New players' faces match today's NBA: about one in five American-born players is white, as on real rosters, white players no longer come out with skin dark enough to pass for someone else, and skin tones overall are drawn from the real league's. A player born in France now usually looks it, and one born in Czechia, the UK, the U.S. Virgin Islands, the Republic of the Congo or Cabo Verde gets a face from his own country rather than a random one.",
	},
	{
		n: 116,
		date: "2026-11-02",
		text: "3D game: a good ball handler sets up his screen - as the big comes up to screen for him, he takes his man a hard dribble the other way, then comes back off it shoulder to shoulder with the screener - and the better the handler, the more often he waves the screener up. A fine passer, on his dribble, has his head up reading the floor, looking round to his teammates one after another; a lesser one keeps his eyes on what's in front of him.",
	},
	{
		n: 115,
		date: "2026-11-02",
		text: "3D game: charges and and-ones look right - the man who takes the charge is the one the driver runs into, the driver backs straight off him, and the teammate who pulls him up turns to face him before taking his hands; fouled on a jumper by his own man, that man is out on the shooter as it goes up, not still back in the help.",
	},
	{
		n: 114,
		date: "2026-11-02",
		text: "3D game: a team's best creator runs the offense - the star with the handle has the ball in his hands and gets his own shot off the pick-and-roll or one-on-one, setting up his pull-up with a hesitation - while bigs and role players keep it simple and move the ball on, no crossover show where they stand.",
	},
	{
		n: 113,
		date: "2026-11-02",
		text: "Realistic Draft Prospects: fixed lopsided ratings - no more top prospects all at 98 mid-range, free throws are no longer capped around 51 for the whole class, and skills no longer pile dozens of prospects onto one exact number. Only classes generated from now on change.",
	},
	{
		n: 112,
		date: "2026-11-02",
		text: "Realistic Front Offices: free agency always works the realistic way when the mode is on - the separate Realistic Free Agency setting is gone.",
	},
	{
		n: 111,
		date: "2026-11-02",
		text: "Face aging is easier on hair and beards: most players keep their hairstyle their whole career, balding is rare and comes late, big full beards are uncommon, and plenty of players stay clean-shaven. Faces age instead through lines and filling out, slowly, each player at his own pace.",
	},
	{
		n: 110,
		date: "2026-11-02",
		text: "Realistic Front Offices: CPU teams never give away a draft pick for nothing - not to each other, and not to you.",
	},
	{
		n: 109,
		date: "2026-11-01",
		text: "3D game: a heave from way out - farther than any jumper - goes up two-handed like a floater: the ball brought up from his waist and pushed up and out at the rim off both hands, lofted, not thrown.",
	},
	{
		n: 108,
		date: "2026-11-01",
		text: "3D game: scoring off an assist, the scorer turns and points at the man who found him - easy about it, the arm loose and the elbow bent, not stuck out straight - or points back at him on his way down the floor.",
	},
	{
		n: 107,
		date: "2026-11-01",
		text: "3D game: a dribbler's free arm is a forearm across at his man's chest, and it comes in off the man's face when they are right up on each other - no more hand on the defender's nose.",
	},
	{
		n: 106,
		date: "2026-11-01",
		text: "Realistic Front Offices: CPU teams draft the most talented prospect more often instead of reaching for a position they're short at (point guards especially). Position fit now only decides between prospects who are about equally good.",
	},
	{
		n: 105,
		date: "2026-11-01",
		text: "3D game: a hack, a reach-in or a poke at the dribble lands on the ball or the arm it goes for - the defender's hand meets it, not a swipe at the air beside it.",
	},
	{
		n: 104,
		date: "2026-11-01",
		text: "3D game: a real tip-off - the two jumpers crouch set at the circle, the official tosses it and backs out of the way, and the winner goes up with one arm and taps the ball with his hand at the top of his jump while the other man reaches for it. The camera comes in close on the circle for it, and the crowd is on its feet for the opening tip.",
	},
	{
		n: 103,
		date: "2026-11-01",
		text: "3D game: officials signal with their hands as NBA refs do - a fist up for the whistle, a fist for a charge, fists rolled for a travel, three fingers up for a three.",
	},
	{
		n: 102,
		date: "2026-11-01",
		text: "3D game: after a steal or a rebound, players take off up the floor each in their own time, not all on the same count.",
	},
	{
		n: 101,
		date: "2026-11-01",
		text: "3D game: a defender's hand up at the man with the ball stays short of his face - no more palm on his nose - and the dribbler's free arm comes in off a man's face too.",
	},
	{
		n: 100,
		date: "2026-11-01",
		text: "3D game: hanging on the rim after a dunk, his fingers hook over the iron.",
	},
	{
		n: 99,
		date: "2026-11-01",
		text: "3D game: baggy shorts hang down off a raised knee or a seated player's thighs instead of wrapping them like a sleeve.",
	},
	{
		n: 98,
		date: "2026-11-01",
		text: "3D game: hands go up for a rebound spread and cupped for the ball, and a high or low five is open palm to open palm.",
	},
	{
		n: 97,
		date: "2026-11-01",
		text: "3D game: dapping up after the game, or pulling a teammate up off the floor, hands clasp - fingers wrapped round, thumbs up - not two flat palms.",
	},
	{
		n: 96,
		date: "2026-11-01",
		text: "3D game: a defender contesting a shot puts his hand up with his fingers spread wide, palm to the shooter.",
	},
	{
		n: 95,
		date: "2026-11-01",
		text: "3D game: officials blow their whistles - the whistle in his mouth as he makes the call.",
	},
	{
		n: 94,
		date: "2026-11-01",
		text: "3D game: a hand on another player - a hand check, boxing out, a contest up close - lies flat on him, fingers open.",
	},
	{
		n: 93,
		date: "2026-11-01",
		text: "3D game: the ball squashes against the floor as it bounces - dribbled, bounce-passed or loose.",
	},
	{
		n: 92,
		date: "2026-11-01",
		text: "3D game: players yell - mouth open, jaw dropped - slamming a dunk, swatting a block, flexing and celebrating.",
	},
	{
		n: 91,
		date: "2026-11-01",
		text: "3D game: each frame is about 15% cheaper to draw, for smoother play on phones.",
	},
	{
		n: 90,
		date: "2026-11-01",
		text: "3D game: the net wraps round the ball going through it and is pulled down with it before it snaps back up.",
	},
	{
		n: 89,
		date: "2026-11-01",
		text: "3D game: the home team's mascot is gone, t-shirt toss and all.",
	},
	{
		n: 88,
		date: "2026-10-31",
		text: "3D game: coming out of a timeout, players walk round the official holding the ball instead of through him.",
	},
	{
		n: 87,
		date: "2026-10-31",
		text: "3D game: at a timeout the ball goes to an official, who holds it through the break and gives it to the inbounder after. Officials now hold the ball in both hands.",
	},
	{
		n: 86,
		date: "2026-10-31",
		text: "3D game: at timeouts the mascot throws t-shirts up into the crowd.",
	},
	{
		n: 85,
		date: "2026-10-31",
		text: "3D game: the home team has a mascot - a big furry one in the team's colors and jersey. He's behind the baseline through the game, arms up for the home side's big plays, and out on the floor dancing at timeouts.",
	},
	{
		n: 84,
		date: "2026-10-31",
		text: "3D game: a defender being backed down in the post has a forearm in his man's back as he gives ground.",
	},
	{
		n: 83,
		date: "2026-10-31",
		text: "3D game: a low pass goes round a defender's legs instead of through them.",
	},
	{
		n: 82,
		date: "2026-10-31",
		text: "3D game: a ball handler with a defender right up on him holds him off with his free arm, bent and out between the ball and his man.",
	},
	{
		n: 81,
		date: "2026-10-31",
		text: "3D game: in the handshakes after the game, a player no longer jogs straight through the man waiting for him and then turns back to dap him up.",
	},
	{
		n: 80,
		date: "2026-10-31",
		text: "3D game: nobody walks over a player down on the floor after taking a charge - everyone goes round him, and the teammate coming to pull him up comes round to his feet.",
	},
	{
		n: 79,
		date: "2026-10-31",
		text: "3D game: a pass goes round a defender's outstretched hand instead of straight through it.",
	},
	{
		n: 78,
		date: "2026-10-31",
		text: "3D game: players cast soft shadows of their own shape across the floor from the arena lights, not just a dark spot under their feet.",
	},
	{
		n: 77,
		date: "2026-10-31",
		text: "3D game: a defender stepping aside to let a driver go up no longer crosses behind him to the other side, brushing right past him.",
	},
	{
		n: 76,
		date: "2026-10-31",
		text: "3D game: no more hitch in the picture as a pass or a shot leaves a player's hands - smoother play, most of all on phones.",
	},
	{
		n: 75,
		date: "2026-10-31",
		text: "3D game: a loose ball bouncing or rolling around is knocked aside by a leg or a body in its way instead of going through it.",
	},
	{
		n: 74,
		date: "2026-10-31",
		text: "3D game: the ball in a player's hands turns with him and keeps its print as it goes from hand to hand, instead of always showing the camera the same face. Hands right by a loose ball close their fingers on it.",
	},
	{
		n: 73,
		date: "2026-10-31",
		text: "3D game: a defender picking up the ball handler reads the drive coming - he no longer runs out at a man who is about to attack him and gets blown by.",
	},
	{
		n: 72,
		date: "2026-10-31",
		text: "3D game: the ball no longer passes through a player's own legs on his dribble - between the legs, crossovers and plain bounces all go round his thighs and shins.",
	},
	{
		n: 71,
		date: "2026-10-30",
		text: "3D game: players' hands have real fingers now - jointed, curled naturally, with nails up close, no more mitten. On the ball they wrap it: laid over it when holding it, spread over the top of it at every dribble, and a shooter's hand hangs loose off his wrist on the follow-through.",
	},
	{
		n: 70,
		date: "2026-10-30",
		text: "3D game: a defender who ends up right on a jump shooter gets a hand up at the shot instead of standing there in his stance watching it go.",
	},
	{
		n: 69,
		date: "2026-10-30",
		text: "3D game: no more boxing out the air on a rebound, or fighting for position with a player who isn't there.",
	},
	{
		n: 68,
		date: "2026-10-30",
		text: "3D game: an and-one looks like one. The defender who fouled the shooter is right on him, hand across him as he lets it go, instead of swiping at the air a second later from across the floor. And nobody jab-steps or pump-fakes at an empty floor anymore.",
	},
	{
		n: 67,
		date: "2026-10-30",
		text: "3D game: a player backing down in the post now always has his defender on his back. The defender steps around him as the entry pass comes and gives ground with him. If nobody can get there in time (his man still trailing him down the floor, say), he faces up and takes it in on the dribble instead of backing into empty space.",
	},
	{
		n: 66,
		date: "2026-10-30",
		quiet: true,
		text: "Football 3D game: replays go in and out behind the same sweep as basketball's - a band in the colors of the team that made the play, its logo in the middle - instead of a dip to black.",
	},
	{
		n: 65,
		date: "2026-10-30",
		quiet: true,
		text: "Football 3D game: Key plays, like basketball's. Pick a length next to the speed and the game plays as its big moments - touchdowns, takeaways, long gains, kicks that count, lead changes - with the score catching up in between, and every play of a close finish. What counts as close is in Global Settings.",
	},
	{
		n: 64,
		date: "2026-10-30",
		quiet: true,
		text: "Football 3D game: drawn the way the basketball 3D game is - at most 60 frames a second (a 120 Hz screen no longer draws twice as many), a steady 30 on a device that can't keep up, 30 while paused, and nothing at all while it's scrolled off screen. Phones run cooler.",
	},
	{
		n: 63,
		date: "2026-10-30",
		text: "Realistic Front Offices with Realistic Free Agency turned off: CPU teams now look at free agents every day instead of most days sitting it out, so decent players no longer sit unsigned all summer.",
	},
	{
		n: 62,
		date: "2026-10-30",
		text: "3D game: the shot clock on the court matches the game's own shot clock at every play again, instead of drifting a second or two off after some resets.",
	},
	{
		n: 61,
		date: "2026-10-30",
		text: "3D game: phones and tablets now draw at 60 frames a second, like computers. They only drop to 30 if they really can't keep up.",
	},
	{
		n: 60,
		date: "2026-10-30",
		text: "3D game: defenders read a ball handler's dribble up the floor as one continuous move, so they pick him up in stride instead of setting up for him to stop - fewer handlers slipping past their man without trying to.",
	},
	{
		n: 59,
		date: "2026-10-30",
		text: "Player Stats: switching between Regular Season, Playoffs, Combined and a single playoff series no longer scrambles the columns. The Contract Value column stays in every view - always the player's regular-season value against his salary, rather than a few playoff games against a full year's pay - the Shot Locations column headers line up again, the YOE heading is over years in the league instead of over Age, and the career and all-seasons tables keep their own sort and column settings.",
	},
	{
		n: 58,
		date: "2026-10-30",
		text: "3D game: defenders stay with their man instead of drifting off and coming back. A defender no longer heads for a spot his man has already left, so a ball handler who turns the corner doesn't slip past him by accident, he doesn't sprint ahead to where a drive ends and wait there, and he no longer runs right past a ball handler he's stepping up to pick up. A post or cutter's defender no longer turns and runs away from his man after the catch, only to turn back and jump at the shot. When he has to turn and run to stay in front of a drive, he keeps his head and shoulders turned toward the ball.",
	},
	{
		n: 57,
		date: "2026-10-30",
		text: "Highlight reels now always include every shot taken in the last 3 seconds of a quarter or overtime, made or missed.",
	},
	{
		n: 56,
		date: "2026-10-30",
		text: "3D game: timeouts and breaks between quarters now look like an NBA huddle - chairs are set out in front of each bench, the five players on the floor sit down in them facing their coach, who walks over and kneels in front of them, the rest of the team gets up off the bench and stands around behind them, and everyone breaks together as the timeout ends. Players heading to their own huddle walk around the other team's instead of through it. Also fixed: a player who contests a shot and then goes up for the rebound no longer drops to the floor in a single frame between the two jumps.",
	},
	{
		n: 55,
		date: "2026-10-30",
		text: "3D game: when a player takes a charge, the teammate who comes over to help them up now stands at their feet, grabs both of their hands, and actually pulls them up by them - hands gripped the whole way - instead of reaching down somewhere near them.",
	},
	{
		n: 54,
		date: "2026-10-30",
		text: "3D game: dunks look like real dunks - players rise to the rim and come back down at a natural speed instead of popping up and dropping in a quarter of a second, so the takeoff, the slam and the hang on the rim are all easy to see (especially in replays).",
	},
	{
		n: 53,
		date: "2026-10-30",
		text: "3D game: stars go one-on-one more. Players who create their own shot well get the floor cleared for them and isolate up to three times as often as most. At many timeouts the home team's dance team now runs out and performs at center court while the teams huddle, then clears the floor as play resumes. Also cleaned up a few awkward moments: on a charge, the player who ran into the defender backs off instead of standing over them, and the teammate who helps them up comes around rather than walking through people. At the final horn, players caught in a scramble step apart, and players heading to dap each other up no longer walk on top of each other. Fixed: a defender leaving the ball handler to follow a cutter, which could leave the ball handler wide open for seconds.",
	},
	{
		n: 52,
		date: "2026-10-30",
		text: "Realistic Front Offices has a new setting, Realistic Free Agency (on by default). Turn it off to keep the smart CPU teams with regular BBGM free agency and re-signing: you negotiate and sign like normal, players treat every team the same, asking prices follow what CPU teams would really pay, and CPU teams decide who to sign by their own valuation.",
	},
	{
		n: 51,
		date: "2026-10-30",
		text: "Realistic Front Offices has its own difficulty setting in League Settings (Game Modes > Front Office Difficulty): Easy, Realistic (the default), Hard or Insane. Realistic puts you on an even footing with CPU teams; higher makes them want a surer gain before they trade with you, lower makes them easier to deal with. The regular difficulty settings still do nothing in this mode.",
	},
	{
		n: 50,
		date: "2026-10-30",
		text: "Realistic Front Offices: Trade Proposals works like regular BBGM again - same page, same refresh button - but each CPU team offers what it would really give for one of your players or picks, so every offer there is one it will accept. The page can take several seconds the first time; after that it's quick until the offers change.",
	},
	{
		n: 49,
		date: "2026-10-30",
		text: 'Recaps in a women\'s league now say she and her instead of he and his, and "six players in double figures" instead of "six men", in game and day recaps alike.',
	},
	{
		n: 48,
		date: "2026-10-30",
		text: "Recaps no longer call it an upset when a team with a clearly better record beats a worse one, even if the betting line had it the other way. The All-Star Game recap gets more headlines and puts the dunk contest and three-point shootout in their own paragraph.",
	},
	{
		n: 47,
		date: "2026-10-30",
		text: 'Recaps: when a team was behind with two minutes left and the winning basket is already in the first sentence, the finish now says how the last two minutes went ("The Spurs were up 120-116 with two minutes left. The Nuggets outscored them 13-6 from there.") instead of skipping straight to the final score.',
	},
	{
		n: 46,
		date: "2026-10-30",
		text: "Playoff recaps always say which game of which round it was in the first sentence (\"...113-111 in Game 1 of the Finals\"), and a title recap says when it's the franchise's first championship (or a repeat) right up top instead of in the last line.",
	},
	{
		n: 45,
		date: "2026-10-30",
		text: "Realistic Front Offices: pending deals and bidding are gone - trades work like regular BBGM again, and the header bell and the Pending Deals setting are removed. CPU teams still won't take less from you than another team would give them: if a team turns you down because someone else would pay more, it now just says it has a better offer elsewhere, without saying who.",
	},
	{
		n: 44,
		date: "2026-10-30",
		text: "Day recaps: a season high or a milestone for a player the recap hasn't mentioned yet now says whose player he is (\"the Thunder's Marcus Vaughn set a season high with 32 points\").",
	},
	{
		n: 43,
		date: "2026-10-30",
		text: 'Recaps: in a blowout, the star\'s line can say how little he played ("28 points in just 26 minutes"), and the day recap\'s standings list says "climbed" once instead of for every team.',
	},
	{
		n: 42,
		date: "2026-10-30",
		text: 'Recaps now and then tag a conference leader in the first line, the way the wire does ("The Raptors held off the East-leading Knicks 114-109"), and the day recap\'s list of comebacks no longer says "to beat" every time.',
	},
	{
		n: 41,
		date: "2026-10-30",
		text: "Recaps no longer skip the part of a game that made it close: a 20-point lead that shrank to 3 in the fourth, a team that came back late before losing, or a lead the other side built after halftime in a game won in overtime are all told now, in order. The day recap opens on the game its headline is about (with the streak it ended, when that's why it's the headline), and a few more awkward bits are fixed, like \"at the buzzer... but time had run out\".",
	},
	{
		n: 40,
		date: "2026-10-30",
		text: 'Recaps: when both teams come in with the same record, the first line now shows it for both of them instead of only one, and a few clumsy sentences that used the same verb twice ("They led the rest of the way and led by as many as 27", "had 31 points... had a triple-double") are gone.',
	},
	{
		n: 39,
		date: "2026-10-30",
		text: 'Recaps read more like a reporter wrote them: after a player\'s first mention he goes by his last name ("Ingram\'s layup tied it"), and now and then a team goes by its city ("for Indiana"). Game recaps open in more ways - a streak first, a player first, or where a road win happened ("beat the Celtics 102-91 in Boston") - and the halftime score and the biggest lead share a sentence more often. Day recaps sometimes move around the league with a city ("In Charlotte, ..."), and "Game 2 in Golden State" is now "Game 2 at the Warriors\' place".',
	},
	{
		n: 38,
		date: "2026-10-30",
		text: "3D game: the building looks a lot more like an NBA arena. Every fan has a real face and a body with arms and hands, the stick-figure people along the court are gone, and the courtside seats behind the baskets and in the corners are full of real-looking fans in padded chairs - on their phones, holding drinks, clapping when their team scores and up waving when the place erupts. The officials wear the NBA's gray, the benches have high-backed chairs with the staff in a row behind them, a cooler and towels, the stanchions show the home team's name, and there's a sideline reporter, security, TV cameras in the corners, and moppers who wipe the floor during breaks. After the game there's no more handshake line: players find a few of the other team around midcourt for daps and hugs before heading off, the head coaches meet at the scorer's table, and the officials leave the floor.",
	},
	{
		n: 37,
		date: "2026-10-30",
		text: "3D game: a shot blocked by a man trailing the play is now a chase-down - he runs the shooter down and gets a hand on it from behind, instead of turning up in front of him out of nowhere. A travel now shows the player carrying the ball a stride or two too many before the whistle, and the arena has tunnels into the lower bowl. Fixed: a defender's arms reaching into the man he's guarding, a missed layup passing through the net, a defender sliding out of bounds along the baseline, a second crossover snapping the ball up off the floor, and a player's body snapping forward as he takes off.",
	},
	{
		n: 36,
		date: "2026-10-30",
		text: "Realistic faces: Black players have black hair now - about a third were getting brown hair and beards, and made-up players who already have it get fixed at the next preseason. Fewer redheads and blonds, no more blush or cheek scribbles, and draft prospects look their draft-day age. Facial hair is different for every player: some already have a goatee or even a beard as rookies, some start late, some stay clean-shaven their whole career, and some shave it off or trim it back partway through. With Face Aging, every season's face is kept (click a player's picture to see them all), the latest one always matches his picture, and a retired player's face never changes again.",
	},
	{
		n: 35,
		date: "2026-10-30",
		text: "3D game: you can start to tell who the stars are. A great shooter now and then pulls up from a few steps behind the line, and sometimes turns and heads back up the floor before his three is even through; a great ball handler can cross a slow defender up so badly his feet go out from under him (an average one hardly ever does). A ball handler with his man right up on him turns his shoulder into him to protect the ball, and two players face to face no longer lean into each other until their heads overlap.",
	},
	{
		n: 34,
		date: "2026-10-30",
		text: "New Draft setting, Realistic Draft Prospects (needs God Mode): random draft classes come out with skills spread out and paired like real NBA players' - more true non-shooters, 3-point shooters who aren't automatically good from mid-range, ball handlers who aren't all passers. It only changes classes generated after it's turned on, and replaces Specialized Draft Prospects if both are on.",
	},
	{
		n: 33,
		date: "2026-10-29",
		text: "3D game: a quarter that runs out without a shot now ends the way it does in the NBA - with a few seconds left, the man with the ball races up the floor with it as the horn goes instead of standing there with it, and more often than not he gets a shot or a heave off a split second after the horn. The officials run onto the floor waving it off, and it doesn't count even if it goes in.",
	},
	{
		n: 32,
		date: "2026-10-29",
		text: "3D game: fouls look like fouls - a reach-in is a chop down at the ball that jerks it in the ball handler's hands, a help man a step late knocks the driver off balance, and a cutter held up gets grabbed and looks for the call. The official then signals what it was - a chop on his wrist for a hit, a hand round it for holding, hands on his hips for blocking, a fist punched out for a charge - and points the way it goes.",
	},
	{
		n: 31,
		date: "2026-10-29",
		text: "3D game: dribbling looks more like real basketball - walking it up with nobody near him, a player stands tall and bounces it easy at his waist; with his man up on him he gets down in his stance and pounds it quicker; and every player has his own stance, rhythm and dribble height. Turnovers outside a set play now look like the real thing too - a pass picked off in the lane, the ball stripped off the dribble, a pass thrown away past the man it was meant for, a charge, a travel - instead of the ball just flying to the defender.",
	},
	{
		n: 30,
		date: "2026-10-29",
		text: "3D game: the ball no longer jumps into a player's hands - picked up off the dribble or off the floor, it comes up into his hands as they close on it, and passes always come out of the passer's hands instead of straight up out of a bounce of his dribble.",
	},
	{
		n: 29,
		date: "2026-10-29",
		text: "3D game: end-of-quarter heaves now happen in the time that was actually left - the inbound goes straight to the shooter, he races up the floor and lets it fly as time runs out, with a real heave thrown from over his head on the run instead of a 70-foot jump shot, and his man chasing him instead of standing in his face. The game clock also keeps running at real speed while a shot is in the air or the ball bounces out of bounds, instead of crawling, and the horn goes with the heave in the air.",
	},
	{
		n: 28,
		date: "2026-10-29",
		text: "3D game: players on offense no longer hang around in the lane - a big who ducks in to seal his man pops right back out, and anybody left standing in there steps out to the short corner or dunker spot before three seconds are up. The 3D court also does about half the work it did each frame, so it should run smoother and cooler on phones.",
	},
	{
		n: 27,
		date: "2026-10-28",
		text: "Realistic Front Offices: pending deals now stay open for two full sims after they open or get a new bid (a sim being one press of Play, however many days), so a bid made right before someone sims can't win before everyone else gets a sim to answer it. Every pending deal is decided by the last day before the trade deadline. Your own big trades with CPU teams (one of their 5 best players, or a 1st) now become pending deals too: the CPU team agrees, other teams get two sims to top it, and if nobody does it goes through.",
	},
	{
		n: 26,
		date: "2026-10-28",
		text: "Realistic Front Offices: when a pending deal is about to go to a better bid, the team it was agreed with now gets to answer with the most it would really pay for the same players. So a bid wins only if it beats what every CPU team would actually give - no more stealing a player just because nobody else got a chance to match.",
	},
	{
		n: 25,
		date: "2026-10-28",
		text: 'Realistic Front Offices: the "Pending deal" button is now a bell in the header with a red count of pending deals and trade proposals made to your team. A contender\'s pending deal now says how much it raises its title chance, and a player thrown in just for salary no longer counts as "help now" in what a team wants.',
	},
	{
		n: 24,
		date: "2026-10-28",
		text: 'Realistic Front Offices: a bid on a pending deal can now also ask for more of that team\'s players to make the salaries work - before, adding one (say, to match salary with a team over the cap) got the offer turned down as "part of a pending deal". "What would make this work?" works on bids too.',
	},
	{
		n: 23,
		date: "2026-10-28",
		text: 'Realistic Front Offices: pending deals on Trade Proposals now show each player\'s age and ovr/pot, why each team is making the deal ("A contender adding for a title run", "Rebuilding, for later", "Saves money"...) and what it wants most in a bid (players who help now, young players and picks, or cap relief).',
	},
	{
		n: 22,
		date: "2026-10-28",
		text: "Realistic Front Offices: when two CPU teams agree a deal that's open for bids, a \"Pending deal\" button now shows in the header (it takes you to Trade Proposals) and everyone's phone gets a notification. The front office breakdown on a trade's summary page now shows without God Mode. New leagues start with Budget off.",
	},
	{
		n: 21,
		date: "2026-10-28",
		text: 'Realistic Front Offices: the trading block now shows what the market would pay - put a player up and teams bid what he\'s worth around the league (contenders will offer firsts for a good young starter), and the position and skill tags work too, with each bid including a player you asked for. Salaries are left out, so make the money work before you offer. The "!" button in the header is gone.',
	},
	{
		n: 20,
		date: "2026-10-28",
		text: "3D game: lighter on phones - it now draws a steady 30 frames a second instead of running your phone flat out, stops drawing when you scroll away from the court, and does less work per frame, so it should run smoother and cooler.",
	},
	{
		n: 19,
		date: "2026-10-28",
		text: "Watching a league-mate's live game: if their broadcast stops before the game is over on your screen, your game keeps playing on from where you are (with your own controls) instead of jumping to the final. The app also checks for updates whenever you come back to it - if you see \"Update Available\", tap it so you have all of today's live-game fixes.",
	},
	{
		n: 18,
		date: "2026-10-28",
		text: "Live games: the score bar and the ticker at the bottom no longer show the final of a game that's still playing out live - yours, or a league-mate's you're watching (or that's still being broadcast). It shows up once the game has played out.",
	},
	{
		n: 17,
		date: "2026-10-28",
		text: 'Player Stats: with a team picked, the Regular Season / Playoffs / Combined menu now also lists each playoff series that team played (like "R1 vs WAS") - pick one to see the stats from just that series, advanced stats included.',
	},
	{
		n: 16,
		date: "2026-10-28",
		text: "Watching a league-mate's live game: switching to another app (or the person simming switching apps) no longer ends it for you - no more jumping straight to the final with the score showing up top. When you come back it picks up where they are.",
	},
	{
		n: 15,
		date: "2026-10-28",
		text: "Realistic Front Offices: \"What would make this work?\" now names the CPU team's price - the cheapest deal it would take for the player you asked for - instead of almost always saying it doesn't see a deal. Whether the price is worth it is up to you.",
	},
	{
		n: 14,
		date: "2026-10-28",
		text: "Fixed a playoff game that was already played sometimes showing up again under Upcoming Games (with Watch/Sim buttons) after catching up on a league-mate's sims.",
	},
	{
		n: 13,
		date: "2026-10-28",
		text: "Box scores: Lineups can now switch between 5-man, 4-man, 3-man and 2-man groups, and there's a new On/Off section - pick any player on either team and see how his team (or the other team) did with him on the floor vs. off it: +/-, ratings, eFG%, rebounding, assist, block, steal and turnover rates. The shooting, rebounding and other rate stats show for games played from now on.",
	},
	{
		n: 12,
		date: "2026-10-28",
		text: "3D game: a shooter with a hand right in his face sometimes leans away from it as he rises - an off-balance jumper instead of the same straight-up shot every time.",
	},
	{
		n: 11,
		date: "2026-10-28",
		text: 'No more "database error ... the operation was aborted - maybe your browser isn\'t letting the game store any more data" popup when coming back to the app on your phone. Nothing was ever wrong; the warning now only shows when storage really is nearly full.',
	},
	{
		n: 10,
		date: "2026-10-28",
		text: "Realistic Front Offices: CPU teams now treat all payroll above the league minimum as real money, not just payroll over the cap - so bad teams with cap room stop handing out long max deals to mediocre young players. They also have a more accurate idea of what cap room buys in free agency.",
	},
	{
		n: 9,
		date: "2026-10-28",
		text: "3D game: poor passers stare down where the ball is going before they throw it; great passers see it late and now and then throw it without looking.",
	},
	{
		n: 8,
		date: "2026-10-28",
		text: "The game flow chart (score and win %) now always uses the two teams' colors, and shows during live games too, under the box score, filling in as the game goes. The faces in the Lineups section are plain now - no colored boxes around them.",
	},
	{
		n: 7,
		date: "2026-10-27",
		text: "Realistic Front Offices: CPU teams now judge much better which players will re-sign with them - a star on an expiring deal is worth more to them in a trade, a fringe veteran less.",
	},
	{
		n: 6,
		date: "2026-10-27",
		text: "The latest from Basketball GM: more options for how real draft prospects are rated (and the best prospects in career/peak modes can now be better than a usual #1 pick), real player overrides can be loaded from a URL in Global Settings, and the game copes better with browser translation.",
	},
	{
		n: 5,
		date: "2026-10-27",
		text: "Realistic Front Offices: CPU teams got smarter. They haggle before agreeing to a trade, won't make a rival contender better (yours included), and treat payroll over the cap - and the luxury tax - as real money, so no more max deals to role players. Full rosters still sign a clearly better free agent during the season, and draft-week pick swaps for nothing are gone.",
	},
	{
		n: 4,
		date: "2026-10-27",
		text: "3D game: players no longer move in lockstep - after a rebound, a shot or a free throw each one reacts on his own beat. Also fixed blocks made from way across the floor.",
	},
	{
		n: 3,
		date: "2026-10-27",
		text: "3D game: more of each player's ratings show. Good rebounders crash the glass and box out, poor ones watch. Tired players with low endurance get their breath at the line and get back slower. Poor passers sometimes hit cutters late. Rim protectors go up by their leaping. Smart players keep working off the ball. Good handlers dribble low, poor ones high.",
	},
	{
		n: 2,
		date: "2026-10-27",
		text: "3D game: every shooter has his own form - his own release (high, quick or the usual) and his own way of landing - and poor shooters push the ball instead of shooting it pure.",
	},
	{
		n: 1,
		date: "2026-10-27",
		text: "3D game: shooters get their own shots off their own way - step-backs, side-steps, hesitation pull-ups, crossovers, fadeaways and elbow turnarounds, by their handle, shooting and go-to moves. A hard closeout can get shot-faked and driven past.",
	},
];
