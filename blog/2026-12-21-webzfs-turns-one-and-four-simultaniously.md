---
title: "WebZFS Turns One or Four, depending on your perspective"
date: 2026-12-21
tags: [anniversary, announcement, thoughts]
---

# WebZFS Anniversary

![](./images/cake.gif)

On December 21st, 2025 I created an empty repo on GitHub with a readme and a license in it. Three days later, on Christmas Eve, I pushed the latest existing code from my local gitea instance to github and called it v0.55 Alpha.

My plan at the time was simple. If it turned out to be horrible, I just wouldn't tell anyone, and no one would ever know I tried to make my own thing. I'd quietly go on with my life.

That plan did not survive contact with the internet. I should have listened to von Clausewitz. Anyway... here we are a year later, with almost 500 commits, an issue and PR counter closing in on 330, three supported platforms, a Cockpit plugin, and a release candidate. So since its the time of the year people look back and reflect on things, lets do the same.

---

## It's one year old, except it's actually fourish

The public repo is a year old. The project is not.

I worked at iXsystems for five years across two engagements, a contractor and later as an employee. During that time I worked on Lumina and on TrueCommand, and in Docs and QA for TrueNAS. All the while I kept running into things where my reaction was "this seems like a dumb way to do this." I'd raise it, and I'd promptly be told that I didn't know what I was talking about and to stay in my lane. While the first part is annoying to hear, the second part is fair. That's how it works when someone is paying you. They pay you to do this thing, not that other thing.

But it gnawed at me, so when iX and I parted ways in the winter of 2022, I finally had the freedom to go find out if I was right or if I was just an idiot. (The survey is still out on that) I started hacking on my own thing in my spare time, on my private Gitea, with no intention of showing it to anyone.

And for good reason. This is what it looked like:

![](../screenshots/0.3/pools-v0.3.jpg)

![](../screenshots/0.2/services-v0.2.jpg)

Yea. I'm a systems and application dev, not a web dev, and it shows.

Those early versions also did a lot more than ZFS. There were pages for NTP, Samba, NFS, users, groups, cron, and a file browser. At some point I realized I was slowly building the exact thing I was trying to get away from, so I scrapped the majority of it.

There's this crazy notion out there of "do one job and do it well"... and I kinda like that mentality. You want an NFS share or an iSCSI target? You can set that up yourself. That's not what I'm trying to accomplish.

What was left was what I actually wanted: simple, to the point, gets out of your way, and lets you do what you need to do. No database. No middleware. No custom tooling. It runs the same `zpool`, `zfs`, and `smartctl` commands you would run at the CLI and shows you what they said.

---

## Then Reddit happened

In March, a user posted WebZFS to r/zfs. They had been moving their own servers and their clients from TrueNAS to vanilla FreeBSD, had been using WebZFS along the way, and wanted to share it. It was a really kind post.

The top reply called it "yet another AI slop project created in 21 dec 2025."

I get it. I really do. There is so much vibe coded junk getting dumped onto the internet that the ZFS subreddit has a running joke about how many days it has been since the last one. Being skeptical of a new project from a name you don't know is healthy. What made this one funny is that I'm the guy who wrote the Klara article on [why you can't trust AI to tune ZFS](https://klarasystems.com/articles/why-you-cant-trust-ai-to-tune-zfs/).  While I dont mind people using AI as a tool for debugging or investigation; I clearly have opinions on using AI to manage your storage. 

I don't normally care about this stuff, but first impressions matter. If someone who could benefit from the project sees "it's all vibe coded" as the first comment and nobody answers it, they never try it. So I addressed it, and then I put a big disclaimer at the top of the readme so I would never have to type it all out again.  Sigh... and yet here I am once again typing it out.

Two things from that thread have stuck with me though.

The first is that I didn't have to defend it alone. People I've worked with for years showed up to vouch for me.  And in the spirit of Open Source, so did complete strangers who had gone and read the code. One of them said it "looks a lot like a hobbyist project, with a lot of weird inefficiencies in the code that an LLM wouldn't do", which is the nicest insult I've ever received. Cheers to you mate, if we ever meet up at a conference I'll buy you a beer.

The second is what the original poster said after it all died down: "they can run their mouth while I run servers using webzfs". I couldn't have said it better.

Oh, and my offer from that thread still stands. Anyone unsatisfied with WebZFS is entitled to a full refund of the purchase price.

---

## The year, in order

- **December 2025, 0.55 Alpha.** It worked. Mostly.  But It also bombed out all over the place with errors for stupid coding mistakes. Mae Cupla.
- **July, 0.75 Beta.** Checkpoints, vdev management, better replication, Fleet View, health analysis, and a whole bundle of themes. Then came the "why won't my pool export" investigator in 0.76 and per-dataset I/O stats in 0.77, which is the `zfs iostat` I've wanted to exist for years.
- **August, 0.78.** NetBSD 11 support landed.
- **September, 0.80 and 0.85.** I figured out that it was relatively simple to run WebZFS inside Cockpit so someone could have cockpit manage the rest of their admin needs. ZFS delegation came next with, ZED event scripts, and custom vdev properties.
- **November, the security audit and 0.87.** WebZFS is root, or close enough to it, on every platform it supports, so I pointed an AI at the repo to find holes, then reproduced and manually verivied everything it spit out, and then most importantly fixed them.  0.87 also got resumable replication which I'm still embaressed I missed, along witha bunch of other small fixes. Oh and Node.js got removed from the install which is a win.
- **November into December, 0.90 and 0.91.** Finally reached RC.

---

## Things I got wrong

A lot.  I'm a pretty straight shooter and I dont have any problem admitting when I've screwed up.  The prior release posts in this folder should be an amusing read if you want to enjoy all the times I was an idiot. 

---

## People are actually using this

As for the writing of this post, WebZFS has 255 stars on github (what an ironic number).  And while github only displays a rolling 2 week window of data under insights, I'm seeing about the same traffic consistently. ~400 clones, and ~250 unique clones every week.  
![](./images/github-traffic-1.jpg)

I built WebZFS for me. I figured that if anyone else ever used it, it would be homelabbers and the odd SOHO setup.

Instead, a few small companies jumped in while it was still an alpha. That was unexpected, but cool. Someone at a power company out on the west coast forked the repo, and I've never heard a word from them, so that's either a production deployment or some guy who thought it looked neat. Someone said they've made money using it, which is more than I can say, though good for them. And someone else installed it on their laptop and the dashboard immediately showed them a pool at 83% that was mostly forgotten snapshots; which is good to hear. People are actually getting use from it.

That last one is my answer, when people ask why a web UI over the CLI. The shell is always going to be the most powerful way to do things. But, fact is, some things are easier to see than to read. It's almost like our brains are naturally hard wired for visual recognition and cognition, and reading is a learned skill... oh wait... 
Also there are a lot of people who are afraid they'll fat finger a command and wreck their data. If an approachable UI means a Windows admin puts the company backups on ZFS and not on NTFS, that's a win for their data.

---

## What I'm most proud of

Years ago a certain person which shall remain nameless told me that cross platform is too difficult to do. I strongly disagreed then and I strongly disagree now. Cross platform is easy if you engineer for it. It's hard if your application is written like crap.

Linux and FreeBSD were the plan from the first line of code, then somebody asked about NetBSD. Since it isn't that far from FreeBSD, it was relatively simple to add; so now there's three. I honestly don't know if a single person is running it on NetBSD, but I don't care. 

If I as a single dev working in his spare time can manage 3 different platforms, a major company with an entire engingeering department can manage more than one. 

I still kinda want to do a Illumos/SmartOS version just to drive the point home further. 

---

## What didn't change

The rules are the same as when I was working on it on my local Gitea:

- It is a front end to the tools you already trust. No database. No hidden state. The system is the source of truth. 
- It binds to localhost ony. If you want to expose it to the world; you can go change that and then you get to be the idiot. I'm not going to do it for you by default.
- You still cannot destroy a pool or a dataset from the UI. Some actions should be made at a command line.
- It will not manage your VMs, your containers, or your shares. There's an old saying, "If you try to optimize for everything, you optimize for nothing." Projects like Sylve are doing great work on the bhyve side, and I'd much rather have two tools that are each good at their job over one that is mediocre at both.

---

## What's next

1.0... well 0.95 first... but then 1.0.

From here it's fixes, polish, and testing. Login restriction will be on by default in the final release, and the installers will ask you who the first administrator is. If you haven't set `RESTRICT_LOGIN=yes` yet, go do that now.

---

## When is 1.0 coming?

I had wanted to get 1.0 out for the 1 year anniversary mark. But I dont think it's ready, it needs a bit more time in the oven to bake.

Time for an anecdote. In the past I worked for a company that had planned a release around a specific date. Nothing wrong with that in particular, except that there were massive underlying issues with it... and they didn't care.  The date had to be hit no matter what.  Entire subsystems not working properly... didn't matter.  Shipping hundreds of unpatched minor CVEs... didn't matter.  Shipping with CVEs that allowed a remote kernel injection immediately after the system booted the first time (yes really)... didn't matter.  Releasing on the date was all that mattered.

IMHO, that is irresponsible and unethical. In any other industry that would potentially make the company criminal liable for damages.  Imagine a car company shipping cars without working seatbelts just because they wanted to meet a shiping deadline.  They'd be sued into the ground.

But for some reason in the software space everyone thinks its ok.  I'd like to thank Tom Jones, one of the hosts of BSD NOW, for sharing this link with me, It's a good read and speaks directly to this issue, https://www.flyingpenguin.com/microsoft-burns-you-scrape-the-ai-myth-of-customer-technical-debt/ 

Anyway to get back on point, I will not release the 1.0 until I feel its ready. Dates be damned.  

---

## Thank you

To everyone who filed a ticket this year: thank you. To everyone who installed an alpha software project from someone they dont know on a machine with real data on it: thank you... and also... wow. To the friends who showed up in a Reddit thread to vouch for me and got called sleeper accounts for their trouble: I owe you a beer.

And to the person who posted that thread in the first place, because they thought a tool they liked might help somebody else: that's the whole point of open source. Thank you.

The ask for year two... or five... is the same as it was for year one(four). I need more people to find the things I did stupidly so I can fix them. If you find something wrong, don't grumble silently. Go yell at me publicly on GitHub. I appreciate it.

---

## On to 1.0.

![](./images/allonsy.jpg)
