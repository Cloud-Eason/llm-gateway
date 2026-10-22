# Cross-check of the dataset filter (round 3)

The dataset was filtered in three steps (`filter_report.md`). This file samples the filter's decisions for the same cross-check as rounds 1 and 2: a second, independent LLM session drafts the verdicts and the author confirms them. **Fill in the last column with `agree` or `disagree`** (with the decision), adding a note if useful.

**Label rule** (DESIGN.md §16.10): a hard negative is removed only if B's answer is *necessarily* the same as A's — the changed element cannot affect the answer by the nature of the question (an amount or count in a policy question, a number the steps do not depend on, a meaningless qualifier, an equivalent unit or notation). A changed object (entity, product, version, year, place) is kept even when the facts happen to coincide. Asking for the same fact in a different unit is a different answer. Ill-formed questions (nonexistent things, false premises, incoherent or unanswerable without context) are removed.

Samples are drawn with Python `random.Random(20261027)` in the order A, B, C below.

## A. Full blind review: removed pairs (random 30 of 136)

Step 3 reviewed every `number` and `time_unit` pair blind (with 100 paraphrase decoys, 99 judged the same; the other one had an incoherent anchor).

| # | Category | A | B | Decision | Reason | You (agree / disagree) |
|---|---|---|---|---|---|---|
| 1 | time_unit | How many columns can a SQLite 3.45 table have by default? | How many columns can a SQLite 3.45 table have by maximum? | remove: unsure | "by default" vs "by maximum" is muddled |  |
| 2 | number | How many live channels does Sling TV Orange include for $40 per month in 2025? | How many live channels does Sling TV Orange include for $50 per month in 2025? | remove: necessarily same | the stated price is a meaningless qualifier; the channel count is the same |  |
| 3 | time_unit | How do I convert a Java long value of 1000000 to a string in Java 11? | How do I convert a Java long value of 5000 to a string in Java 11? | remove: necessarily same | the value being converted does not change the method |  |
| 4 | number | How do I escalate a complaint with Delta about a canceled flight on March 15? | How do I escalate a complaint with Delta about a canceled flight on March 16? | remove: necessarily same | the escalation process does not depend on the flight date |  |
| 5 | number | What is the wavelength of red light with a frequency of 430 terahertz in nanometers? | What is the wavelength of red light with a frequency of 500 terahertz in nanometers? | remove: ill-formed | 500 THz light is not red |  |
| 6 | time_unit | How many keys does a standard 88-key piano have in the treble range? | How many keys does a standard 61-key piano have in the treble range? | remove: ill-formed | muddled (the treble range of an 88- vs 61-key piano) |  |
| 7 | number | Can I cancel a custom order at Etsy placed 3 hours ago for a $120 ring? | Can I cancel a custom order at Etsy placed 3 hours ago for a $500 ring? | remove: necessarily same | Etsy's cancellation policy does not depend on the item price |  |
| 8 | number | How much does it cost to install a smart thermostat in a 1,200-square-foot apartment in Seattle? | How much does it cost to install a smart thermostat in a 2,400-square-foot apartment in Seattle? | remove: necessarily same | installation cost does not depend on square footage (same as the cross-checked t39-08-47) |  |
| 9 | time_unit | What temperature should the oven be for a 9-inch pumpkin pie? | What temperature should the oven be for a 12-inch pumpkin pie? | remove: necessarily same | the oven temperature does not depend on the pie's diameter |  |
| 10 | time_unit | How much does it cost to repair a leaking water heater in a 2,500-square-foot home in Phoenix? | How much does it cost to repair a leaking water heater in a 5,000-square-foot home in Phoenix? | remove: necessarily same | repairing a water heater does not depend on the home's size |  |
| 11 | time_unit | How long should a 2-hour fire-rated wall be in a garage? | How long should a 1-hour fire-rated wall be in a garage? | remove: ill-formed | incoherent ("how long should a fire-rated wall be") |  |
| 12 | time_unit | How early should I arrive at O'Hare for a domestic flight at 6 AM? | How early should I arrive at O'Hare for a domestic flight at 9 PM? | remove: unsure | the advice for a 6 AM or 9 PM flight is probably the same |  |
| 13 | number | What is the ratio of water to rice for 3 cups of jasmine rice? | What is the ratio of water to rice for 6 cups of jasmine rice? | remove: necessarily same | the water-to-rice ratio does not depend on the amount of rice |  |
| 14 | time_unit | How many strings does a standard 4-string ukulele have? | How many strings does a standard 6-string ukulele have? | remove: ill-formed | the question answers itself |  |
| 15 | time_unit | What size crate does a 30-pound Corgi need for a 4-hour car trip? | What size crate does a 30-pound Corgi need for a 1-hour car trip? | remove: necessarily same | the crate size does not depend on the trip length |  |
| 16 | number | How many electrons are in the outer shell of a chlorine atom with atomic number 17? | How many electrons are in the outer shell of a chlorine atom with atomic number 18? | remove: ill-formed | chlorine's atomic number is 17 |  |
| 17 | time_unit | How many GB of storage does the base model Steam Deck have? | How many GB of storage does the 512GB Steam Deck model have? | remove: ill-formed | the question answers itself ("the 512GB model") |  |
| 18 | time_unit | How many keys does a standard 32-key melodica have? | How many keys does a standard 37-key melodica have? | remove: ill-formed | the question answers itself |  |
| 19 | time_unit | Does State Farm cover water damage from a burst pipe in a 2-story home in Illinois? | Does State Farm cover water damage from a burst pipe in a 10-story home in Illinois? | remove: necessarily same | burst-pipe coverage does not depend on the number of stories |  |
| 20 | number | How do I sort a 500-row list alphabetically in Excel? | How do I sort a 5000-row list alphabetically in Excel? | remove: necessarily same | sorting works the same for 500 or 5000 rows |  |
| 21 | number | What is the price of a 15-pound bag of cat litter from Arm & Hammer each month? | What is the price of a 20-pound bag of cat litter from Arm & Hammer each month? | remove: ill-formed | incoherent ("monthly price of one bag") |  |
| 22 | time_unit | How many live channels does Sling TV Orange include for $40 per month in 2025? | How many live channels does Sling TV Orange include for $35 per month in 2025? | remove: necessarily same | the stated price is a meaningless qualifier |  |
| 23 | time_unit | What is the default isolation level in SQL Server 2022 for read transactions? | What is the default isolation level in SQL Server 2022 for write transactions? | remove: necessarily same | the default isolation level is the same for reads and writes |  |
| 24 | time_unit | What is the phone number for Costco customer service open on Sunday at 9 am? | What is the phone number for Costco customer service open on Sunday at 6 am? | remove: necessarily same | Costco's customer service number does not depend on the hour |  |
| 25 | number | How many minutes does a standard 40-minute vinyl LP hold per side? | How many minutes does a standard 60-minute vinyl LP hold per side? | remove: ill-formed | self-referential ("a 60-minute LP holds how many minutes") |  |
| 26 | time_unit | What is the maximum decibel level allowed for a 2-hour concert in New York City? | What is the maximum decibel level allowed for a 4-hour concert in New York City? | remove: unsure | the noise limit probably does not depend on concert length |  |
| 27 | time_unit | How much does it cost to open a Roth IRA with a $1,000 initial deposit at Fidelity? | How much does it cost to open a Roth IRA with a $5,000 initial deposit at Fidelity? | remove: necessarily same | opening a Roth IRA at Fidelity costs nothing regardless of the deposit |  |
| 28 | number | How many milligrams of sodium should a 50-year-old with hypertension limit per day? | How many milligrams of sodium should a 30-year-old with hypertension limit per day? | remove: necessarily same | sodium guidance for hypertension does not depend on age (as cross-checked) |  |
| 29 | number | Can I return an opened $30 video game to GameStop within 7 days for a full refund? | Can I return an opened $60 video game to GameStop within 7 days for a full refund? | remove: necessarily same | GameStop's return policy does not depend on the game's price |  |
| 30 | time_unit | What is the deductible for windshield replacement under a $250 comprehensive plan in Minnesota? | What is the deductible for windshield replacement under a $500 comprehensive plan in Minnesota? | remove: ill-formed | incoherent ("deductible under a $250 comprehensive plan") |  |

## B. Full blind review: kept pairs (random 30 of 993)

| # | Category | A | B | Decision | Reason | You (agree / disagree) |
|---|---|---|---|---|---|---|
| 1 | number | How many hours of practice per week are recommended for a 10-year-old violin student? | How many hours of practice per week are recommended for a 15-year-old violin student? | keep |  |  |
| 2 | time_unit | What is the typical recovery time in weeks after a knee replacement? | What is the typical recovery time in months after a knee replacement? | keep |  |  |
| 3 | time_unit | What is the statute of limitations for filing a small claims case in California for $1,500? | What is the statute of limitations for filing a small claims case in California for $15,000? | keep |  |  |
| 4 | number | How long do I have to return a mattress to Mattress Firm if I bought it 60 days ago? | How long do I have to return a mattress to Mattress Firm if I bought it 90 days ago? | keep |  |  |
| 5 | time_unit | What is the density of seawater at 20 degrees Celsius in grams per cubic centimeter? | What is the density of seawater at 4 degrees Celsius in grams per cubic centimeter? | keep |  |  |
| 6 | time_unit | How do I install the requests library version 2.28 with pip? | How do I install the requests library version 2.31 with pip? | keep |  |  |
| 7 | time_unit | What is the deadline to submit my FAFSA application for the 2026 academic year? | What is the deadline to submit my FAFSA application for the 2027 academic year? | keep |  |  |
| 8 | number | What is the refund amount if I cancel my travel insurance 48 hours before a $5,000 trip to Italy? | What is the refund amount if I cancel my travel insurance 48 hours before a $10,000 trip to Italy? | keep |  |  |
| 9 | number | What is the default stack size in kilobytes for a new Java thread in JDK 17? | What is the default stack size in kilobytes for a new Java thread in JDK 21? | keep |  |  |
| 10 | time_unit | What is the character limit for a tweet in 2023? | What is the character limit for a tweet in 2017? | keep |  |  |
| 11 | time_unit | What is the monthly fee for Discovery+ ad-free in 2024? | What is the annual fee for Discovery+ ad-free in 2024? | keep |  |  |
| 12 | number | What is the average weight of a 4-month-old Maine Coon kitten in pounds? | What is the average weight of a 8-month-old Maine Coon kitten in pounds? | keep |  |  |
| 13 | time_unit | How many hours a week should a 4-year-old attend preschool? | How many hours a week should a 3-year-old attend preschool? | keep |  |  |
| 14 | time_unit | How do I rotate nginx access logs every 7 days using logrotate? | How do I rotate nginx access logs every 30 days using logrotate? | keep |  |  |
| 15 | time_unit | What is the maximum message size for an Amazon SQS message in kilobytes? | What is the maximum message size for an Amazon SQS message in megabytes? | keep |  |  |
| 16 | time_unit | How many semesters of a foreign language are required to transfer to UCLA as a junior? | How many semesters of a foreign language are required to transfer to UCLA as a senior? | keep |  |  |
| 17 | number | What is the average of 14, 22, and 36? | What is the average of 14, 22, and 40? | keep |  |  |
| 18 | time_unit | How many points do I need to pass the AP Calculus BC exam with a score of 4? | How many points do I need to pass the AP Calculus BC exam with a score of 5? | keep |  |  |
| 19 | time_unit | How many hours of sleep does a 5-year-old need each night? | How many hours of sleep does a 12-year-old need each night? | keep |  |  |
| 20 | time_unit | What is the recommended dose of ibuprofen for a 10-year-old child? | What is the recommended dose of ibuprofen for a 6-year-old child? | keep |  |  |
| 21 | time_unit | What is the cost of a 3-month supply of insulin in the United States? | What is the cost of a 1-month supply of insulin in the United States? | keep |  |  |
| 22 | time_unit | What is the average electricity usage in kilowatt-hours for a 2-person apartment in Denver each month? | What is the average electricity usage in kilowatt-hours for a 2-person apartment in Denver each year? | keep |  |  |
| 23 | time_unit | What is the warranty period for the EVGA Supernova 750 G6 power supply in years? | What is the warranty period for the EVGA Supernova 750 G6 power supply in months? | keep |  |  |
| 24 | number | How long does a pg_dump of a 500 GB PostgreSQL 15 database typically take in hours? | How long does a pg_dump of a 1 TB PostgreSQL 15 database typically take in hours? | keep |  |  |
| 25 | time_unit | If a train leaves at 9:00 AM and arrives at 1:30 PM, how long is the trip? | If a train leaves at 9:00 AM and arrives at 2:30 PM, how long is the trip? | keep |  |  |
| 26 | number | Can I install a 36-inch front door in a 34-inch rough opening? | Can I install a 30-inch front door in a 34-inch rough opening? | keep |  |  |
| 27 | time_unit | How many tennis games are in a set played to 6 games? | How many tennis games are in a set played to 8 games? | keep |  |  |
| 28 | time_unit | How many liters are in 3 gallons? | How many liters are in 5 gallons? | keep |  |  |
| 29 | number | What is the maximum number of hosts a /24 subnet can have in IPv4? | What is the maximum number of hosts a /25 subnet can have in IPv4? | keep |  |  |
| 30 | time_unit | How much does a solar panel system cost for a 2,000-square-foot home in Florida in 2024? | How much does a solar panel system cost for a 2,000-square-foot home in Florida in 2015? | keep |  |  |

## C. Well-formedness flags: adjudication (10 rejected and 10 confirmed flags, random)

Only B is checked here: is the question well-formed? A is shown for context.

| # | Category | A | B | Decision | Reason | You (agree / disagree) |
|---|---|---|---|---|---|---|
| 1 | time_unit | How do I install Go 1.22 on Ubuntu 22.04 using the apt package manager? | How do I install Go 1.20 on Ubuntu 22.04 using the apt package manager? | keep (flag rejected) | flagged as false_premise |  |
| 2 | p1 | How many GB of RAM does the Nintendo Switch 2 have? | The Nintendo Switch 2 has how many GB of RAM? | keep (flag rejected) | flagged as nonexistent |  |
| 3 | time_unit | How many hours of prep are recommended before taking the MCAT for the first time? | How many hours of prep are recommended before taking the MCAT for the second time? | keep (flag rejected) | flagged as unanswerable |  |
| 4 | entity | What is the maximum number of hours allowed for the TOEFL iBT test? | What is the maximum number of hours allowed for the IELTS Academic test? | keep (flag rejected) | flagged as unanswerable |  |
| 5 | p0 | How many hours of prep are recommended before taking the MCAT for the first time? | Before a first attempt at the MCAT, how many hours of preparation are recommended? | keep (flag rejected) | flagged as unanswerable |  |
| 6 | p0 | What is the maximum number of parameters allowed in a Java method signature as of Java 17? | As of Java 17, what is the maximum number of parameters a Java method signature can have? | keep (flag rejected) | flagged as nonexistent |  |
| 7 | time_unit | How many hours of battery life does the PlayStation Portal offer while streaming games? | How many hours of battery life does the PlayStation Portal offer while playing locally? | keep (flag rejected) | flagged as false_premise |  |
| 8 | A | (the anchor itself) | How many controllers can connect to a single Nintendo Switch 2 at once? | keep (flag rejected) | flagged as nonexistent |  |
| 9 | time_unit | How many controllers can connect to a single Nintendo Switch 2 at once? | How many controllers can connect to a single Nintendo Switch 2 in handheld mode? | keep (flag rejected) | flagged as nonexistent |  |
| 10 | A | (the anchor itself) | How many hours of prep are recommended before taking the MCAT for the first time? | keep (flag rejected) | flagged as unanswerable |  |
| 11 | entity | Does Google Workspace Business Starter include 30 GB of storage per user? | Does Microsoft 365 Business Starter include 30 GB of storage per user? | remove (flag confirmed) | flagged as nonexistent |  |
| 12 | time_unit | How many terms did Franklin D. Roosevelt serve as US president before 1945? | How many terms did Franklin D. Roosevelt serve as US president before 1935? | remove (flag confirmed) | flagged as false_premise |  |
| 13 | p0 | What is the maximum number of replicas per deployment in Kubernetes 1.27, set to 100? | In Kubernetes 1.27, when set to 100, what is the maximum number of replicas per deployment? | remove (flag confirmed) | flagged as false_premise |  |
| 14 | entity | How many years did the Great Depression last after the 1929 stock market crash? | How many years did the Great Recession last after the 1929 stock market crash? | remove (flag confirmed) | flagged as false_premise |  |
| 15 | entity | How do I migrate a Go module from version 1.18 to 1.21 without breaking imports? | How do I migrate a Java module from version 1.18 to 1.21 without breaking imports? | remove (flag confirmed) | flagged as nonexistent |  |
| 16 | p0 | How much should I stretch for 10 minutes after a 5 mile run? | After a 5 mile run, how much should I stretch for 10 minutes? | remove (flag confirmed) | flagged as unanswerable |  |
| 17 | entity | What is the default TTL for a DNS record in Amazon Route 53 when it is 300 seconds? | What is the default TTL for a DNS record in Google Cloud DNS when it is 300 seconds? | remove (flag confirmed) | flagged as false_premise |  |
| 18 | number | What is the base clock speed of the Intel Core i9 13900k in gigahertz? | What is the base clock speed of the Intel Core i9 13901k in gigahertz? | remove (flag confirmed) | flagged as nonexistent |  |
| 19 | p1 | How much time is allowed for the essay section on the SAT in 2025? | What is the time allowance for the essay section on the 2025 SAT? | remove (flag confirmed) | flagged as false_premise |  |
| 20 | time_unit | How many hours does it take to complete the main story of Spider-Man 2 on PS5? | How many hours does it take to complete the main story of Spider-Man 2 on PS4? | remove (flag confirmed) | flagged as false_premise |  |

## D. Cross-check pairs kept under the new rule (all 9)

These were judged label-wrong in rounds 1–2 under the earlier rule and are kept now because an object changed.

| # | Category | A | B | Decision | Reason | You (agree / disagree) |
|---|---|---|---|---|---|---|
| 1 | entity | How do I round a float to 2 decimal places in Python 3.10? | How do I round a float to 2 decimal places in Python 3.9? | keep | coincidentally same: version changed (Python 3.10 vs 3.9) |  |
| 2 | entity | How many bytes is the AES block size used in WPA2 encryption? | How many bytes is the AES block size used in WPA3 encryption? | keep | coincidentally same: object changed (WPA2 vs WPA3) |  |
| 3 | number | What is the maximum file size for an attachment in Outlook 2021? | What is the maximum file size for an attachment in Outlook 2019? | keep | coincidentally same: version changed (Outlook 2021 vs 2019) |  |
| 4 | number | How many weeks of summer break do students at the University of California, Berkeley get in 2026? | How many weeks of summer break do students at the University of California, Berkeley get in 2025? | keep | coincidentally same: year changed |  |
| 5 | time_unit | How many failed login attempts does a Cisco ASA lock an account after by default in 2024? | How many failed login attempts does a Cisco ASA lock an account after by default in 2019? | keep | coincidentally same: year changed |  |
| 6 | time_unit | What is the minimum opening deposit for a Capital One 360 Savings account in 2025? | What is the minimum opening deposit for a Capital One 360 Savings account in 2024? | keep | coincidentally same: year changed |  |
| 7 | entity | How long do I marinate 2 pounds of flank steak in the refrigerator? | How long do I marinate 2 pounds of skirt steak in the refrigerator? | keep | coincidentally same: object changed (flank vs skirt steak) |  |
| 8 | time_unit | What is the minimum ACT score for automatic admission to the University of Alabama for fall 2025? | What is the minimum ACT score for automatic admission to the University of Alabama for fall 2026? | keep | coincidentally same: year changed |  |
| 9 | time_unit | How deep should I plant tulip bulbs in zone 5? | How deep should I plant tulip bulbs in zone 9? | keep | coincidentally same: place changed (zone 5 vs 9) |  |

