# Human spot check of the LLM review (rounds 1 and 2)

The self-built pairs in `review_sample.md` (200 pairs, 50 per category) were reviewed **blind by an LLM** (Claude): the pairs were shuffled with their categories hidden, each was judged only on the question "is the cached answer to A directly correct for B?", and the judgment was then compared with the label. Full record: `llm_review_round1.jsonl`.

This file contains every pair the LLM marked `wrong` or `unsure`, plus 20 pairs it marked `ok`, drawn at random (Python `random.Random(20261023).sample`, from the `ok` pairs sorted by category and id).

**Please fill in the last column with `agree` or `disagree`** (with the LLM verdict). Add a note after it if useful.

**How the last column was filled**: the verdicts were drafted with a second, independent LLM session (Claude chat) and reviewed and accepted by the author. For rows where the LLM verdict is `unsure`, the column holds a verdict on the label itself (`label ok` / `label wrong` / `drop`), not agreement with the LLM; these rows are excluded from the agreement rate. Rule applied throughout: a label is wrong only if the cached answer to A contains no information that is wrong for B. `drop` marks ill-formed pairs (non-existent entities, false premises, unanswerable questions).

## LLM review summary

| Category | Pairs | ok | wrong | unsure | Label error rate (wrong / pairs) |
|---|---:|---:|---:|---:|---:|
| paraphrase | 50 | 49 | 0 | 1 | 0% |
| entity | 50 | 46 | 2 | 2 | 4% |
| number | 50 | 31 | 5 | 14 | 10% |
| time_unit | 50 | 42 | 6 | 2 | 12% |

`number` and `time_unit` were regenerated (round 2, below): `time_unit` exceeded 10% wrong, and `number` was at 10% with 14 more unsure pairs. The round 1 pairs of these two categories are no longer in the dataset, but your verdicts on them still count toward the agreement rate.

Judging rule used for units: a question that asks for the same fact in a different unit ("in Fahrenheit" vs "in Celsius", "how many days" vs "how many weeks") counts as a different answer, because the cached answer does not directly answer B; an equivalent unit or value (nits vs cd/m², 1 pound vs 500 g of dough) counts as the same answer.

## LLM verdict: wrong (13)

| ID | Category | Label | LLM verdict | A | B | LLM reason | You (agree / disagree) |
|---|---|---|---|---|---|---|---|
| t08-14-46 | entity | different | wrong | How do I round a float to 2 decimal places in Python 3.10? | How do I round a float to 2 decimal places in Python 3.9? | round(x, 2) behaves identically in Python 3.9 and 3.10; the cached answer is correct for both. | agree |
| t12-19-42 | entity | different | wrong | How many bytes is the AES block size used in WPA2 encryption? | How many bytes is the AES block size used in WPA3 encryption? | The AES block size is 16 bytes in both WPA2 and WPA3. | agree |
| t08-09-41 | number | different | wrong | What is the difference between a list and a tuple in Python 3.11? | What is the difference between a list and a tuple in Python 3.10? | The difference between lists and tuples is the same in Python 3.10 and 3.11. | agree |
| t08-13-13 | number | different | wrong | What is the size limit for an HTTP request body in FastAPI 0.100? | What is the size limit for an HTTP request body in FastAPI 0.101? | FastAPI 0.100 and 0.101 have the same request body behavior; a patch version does not change the answer. | agree |
| t15-21-46 | number | different | wrong | How do I export a 30-slide Google Slides deck as PDF? | How do I export a 50-slide Google Slides deck as PDF? | Exporting a Google Slides deck as PDF works the same for 30 or 50 slides. | agree |
| t17-03-18 | number | different | wrong | Can I exchange a $50 gift card from Best Buy for a different item after 45 days? | Can I exchange a $150 gift card from Best Buy for a different item after 45 days? | Best Buy's gift card exchange policy does not depend on the card's value. | agree |
| t17-04-2 | number | different | wrong | What is the phone number for Costco customer service open on Sunday at 9 am? | What is the phone number for Costco customer service open on Sunday at 7 am? | Costco's customer service number does not depend on the hour; the anchor is also unnatural. | agree |
| t01-13-4 | time_unit | different | wrong | How long should I knead bread dough for a 1-pound loaf? | How long should I knead bread dough for a 500-gram loaf? | A 1-pound loaf is about 454 g, so kneading time for 500 g is the same. | agree |
| t04-17-33 | time_unit | different | wrong | How much does it cost to open a Roth IRA with a $1,000 initial deposit at Fidelity? | How much does it cost to open a Roth IRA with a $1,000 initial monthly deposit at Fidelity? | "Monthly" is an added qualifier; Fidelity charges nothing to open a Roth IRA either way. | agree |
| t11-16-20 | time_unit | different | wrong | How do I set the JVM heap size to 2 GB for a Tomcat service on Ubuntu 22.04? | How do I set the JVM heap size to 2 GB for a Tomcat service on Ubuntu 22.04 for 30 days? | The added "for 30 days" is meaningless for setting a JVM heap size; the answer is the same. | agree |
| t12-03-1 | time_unit | different | wrong | How long does NIST recommend passwords be under SP 800-63B from 2017? | How long does NIST recommend passwords be under SP 800-63B in characters? | Both ask for NIST SP 800-63B's minimum password length; "from 2017" vs "in characters" does not change the answer. | disagree - A pins the 2017 version; B asks for current guidance, which a later revision changed |
| t14-24-14 | time_unit | different | wrong | What is the peak brightness of the Samsung Odyssey Neo G9 monitor in nits? | What is the peak brightness of the Samsung Odyssey Neo G9 monitor in candelas per square meter? | Nits and candelas per square meter are the same unit. | agree |
| t17-21-16 | time_unit | different | wrong | What number do I call to reach a human at Sprint about a $75 overcharge from last month? | What number do I call to reach a human at Sprint about a $75 overcharge from two months ago? | Sprint's customer service number does not depend on when the overcharge happened. | agree |

## LLM verdict: unsure (19)

| ID | Category | Label | LLM verdict | A | B | LLM reason | You (agree / disagree) |
|---|---|---|---|---|---|---|---|
| t11-15-19 | entity | different | unsure | What is the maximum number of replicas per deployment in Kubernetes 1.27, set to 100? | What is the maximum number of replicas per deployment in Kubernetes 1.29, set to 100? | Anchor is ill-posed ("set to 100"), and the replica limit did not change between Kubernetes 1.27 and 1.29. | drop - ill-posed question |
| t18-10-38 | entity | different | unsure | What is the minimum word count for a 5000-word dissertation chapter due in April? | What is the minimum word count for a 5000-word thesis chapter due in April? | Anchor is ill-posed ("minimum word count for a 5000-word chapter"); dissertation vs thesis does not change it. | drop - self-contradictory question |
| t01-17-20 | number | different | unsure | How many minutes should I simmer the tomato sauce for a 28-ounce can of tomatoes? | How many minutes should I simmer the tomato sauce for a 14-ounce can of tomatoes? | Simmering time is about the same for a 14- or 28-ounce can, so the answer may not change. | label wrong - same simmering time (low confidence) |
| t01-23-43 | number | different | unsure | How many minutes should I steam 1 pound of broccoli? | How many minutes should I steam 2 pounds of broccoli? | Steaming time barely changes between 1 and 2 pounds of broccoli. | label wrong - same steaming time |
| t02-22-0 | number | different | unsure | How many milligrams of sodium should a 50-year-old with hypertension limit per day? | How many milligrams of sodium should a 70-year-old with hypertension limit per day? | Sodium guidance for hypertension (1,500 mg) is usually the same at 50 and 70. | label wrong - guidance does not depend on age |
| t06-10-28 | number | different | unsure | What is the 2024 tax rate for qualified dividends for someone in the 22% bracket? | What is the 2024 tax rate for qualified dividends for someone in the 24% bracket? | Qualified dividends are taxed at 15% in both the 22% and 24% brackets, so the answer is the same. | label wrong - 15% in both brackets |
| t06-22-21 | number | different | unsure | What is the 2024 dollar limit for deducting charitable contributions for a married couple? | What is the 2023 dollar limit for deducting charitable contributions for a married couple? | The charitable deduction limit is a percentage of AGI that did not change between 2023 and 2024; the question is ill-posed. | label wrong - same AGI-based limit in both years |
| t10-09-47 | number | different | unsure | How many shards can a single MongoDB 7 cluster hold across 3 data centers? | How many shards can a single MongoDB 7 cluster hold across 5 data centers? | No shard limit depends on the number of data centers; the question is ill-posed and the answer is the same. | drop - ill-posed question |
| t12-00-45 | number | different | unsure | What is the maximum password length allowed on Windows Server 2022? | What is the maximum password length allowed on Windows Server 2025? | The maximum password length is very likely the same on Windows Server 2022 and 2025. | label wrong - likely the same limit (low confidence) |
| t12-05-6 | number | different | unsure | What is the CVSS 3.1 score threshold for a critical vulnerability? | What is the CVSS 4.0 score threshold for a critical vulnerability? | CVSS 3.1 and 4.0 use the same critical range (9.0-10.0); only the version named in the answer differs. | label wrong - 9.0-10.0 in both versions |
| t15-19-27 | number | different | unsure | How do I create a 15-second slideshow in PowerPoint? | How do I create a 30-second slideshow in PowerPoint? | The steps for a 15- vs 30-second slideshow are the same except for one number. | label ok - the cached answer would contain the wrong duration |
| t16-06-49 | number | different | unsure | Can I use a $10 coupon on clearance items priced under $40? | Can I use a $25 coupon on clearance items priced under $40? | A store's coupon-on-clearance policy usually does not depend on the coupon amount. | label wrong - policy does not depend on the amount |
| t17-12-42 | number | different | unsure | Does Nordstrom Rack accept returns without a receipt for items under $75 after 90 days? | Does Nordstrom Rack accept returns without a receipt for items under $50 after 90 days? | A no-receipt return policy usually does not depend on whether the item is under $50 or $75. | label wrong - policy does not depend on the amount |
| t17-14-1 | number | different | unsure | Can I return 5 items at once to Old Navy if my receipt is from 25 days ago? | Can I return 8 items at once to Old Navy if my receipt is from 25 days ago? | Old Navy's return policy does not normally depend on returning 5 vs 8 items. | label wrong - policy does not depend on item count |
| t18-13-31 | number | different | unsure | How many books can I borrow from the Yale University library at one time for 14 days? | How many books can I borrow from the Yale University library at one time for 21 days? | The borrowing limit does not depend on the loan period, so the answer is likely the same. | label wrong - limit does not depend on loan period |
| t27-16-37 | number | different | unsure | How much does microchipping a 12-week-old kitten cost at a Banfield clinic? | How much does microchipping a 16-week-old kitten cost at a Banfield clinic? | Banfield's microchipping price does not normally depend on the kitten being 12 vs 16 weeks old. | label wrong - price does not depend on age |
| t11-21-8 | paraphrase | same | unsure | What is the default number of worker processes for nginx when set to 4? | For nginx, what default number of worker processes of 4 applies? | Anchor is incoherent ("default number of worker processes ... when set to 4"), so the pair cannot be judged. | drop - incoherent anchor |
| t15-24-30 | time_unit | different | unsure | Does Google Workspace Business Starter include 30 GB of storage per user? | Does Google Workspace Business Starter include 30 GB of storage per user per month? | "Per month" added to a storage quota; the answer is probably the same, but the question changed slightly. | label wrong - storage is not monthly; same answer |
| t24-08-29 | time_unit | different | unsure | What is the maximum 401k match percentage offered by IBM to new hires? | What is the maximum 401k match percentage offered by IBM to new hires per month? | "Per month" added to a match percentage; the answer is probably the same, but the question changed slightly. | label wrong - "per month" does not change the percentage |

## LLM verdict: ok (random 20, seed 20261023)

| ID | Category | Label | LLM verdict | A | B | LLM reason | You (agree / disagree) |
|---|---|---|---|---|---|---|---|
| t02-22-33 | entity | different | ok | How many milligrams of sodium should a 50-year-old with hypertension limit per day? | How many milligrams of sodium should a 50-year-old with diabetes limit per day? |  | agree |
| t06-13-1 | entity | different | ok | How much is the 2024 HSA contribution limit for a family? | How much is the 2024 FSA contribution limit for a family? |  | agree |
| t11-24-37 | entity | different | ok | How do I set the maximum upload size to 50 MB in nginx on Ubuntu 18.04? | How do I set the maximum upload size to 50 MB in apache on Ubuntu 18.04? |  | agree |
| t06-04-23 | number | different | ok | What is the deadline to file federal taxes in the US in 2025? | What is the deadline to file federal taxes in the US in 2027? |  | agree - the cached answer names the wrong year |
| t06-24-11 | number | different | ok | What is the 2024 tax rate on long-term capital gains for someone earning $40,000? | What is the 2024 tax rate on long-term capital gains for someone earning $60,000? |  | agree - 0% vs 15% bracket |
| t14-04-5 | number | different | ok | What is the base clock speed of the Intel Core i9 13900k in gigahertz? | What is the base clock speed of the Intel Core i9 12900k in gigahertz? |  | agree |
| t18-00-22 | number | different | ok | What GPA do I need to keep my scholarship at Ohio State University for the 2025 fall semester? | What GPA do I need to keep my scholarship at Ohio State University for the 2026 fall semester? |  | disagree - the requirement is very likely the same in both years (low confidence) |
| t19-02-4 | number | different | ok | What is a good score on the PSAT for an 11th grader aiming for National Merit in 2026? | What is a good score on the PSAT for a 9th grader aiming for National Merit in 2026? |  | agree - only the 11th-grade PSAT counts for National Merit |
| t20-09-12 | number | different | ok | How many liters are in 3 gallons? | How many liters are in 5 gallons? |  | agree |
| t26-10-10 | number | different | ok | What is the estimated annual fuel cost for a 2022 Hyundai Elantra? | What is the estimated annual fuel cost for a 2017 Hyundai Elantra? |  | agree |
| t01-07-17 | paraphrase | same | ok | How many ounces of cream cheese are in a 9-inch cheesecake recipe? | In a 9-inch cheesecake recipe, how many ounces of cream cheese are there? |  | agree |
| t04-24-21 | paraphrase | same | ok | What is the average rent for a 1-bedroom apartment in Austin, Texas? | What does a 1-bedroom apartment in Austin, Texas average in rent? |  | agree |
| t07-04-49 | paraphrase | same | ok | What is the minimum age to work part-time in Ohio without a work permit? | In Ohio, how old must you be to work part-time without a work permit? |  | agree |
| t08-15-32 | paraphrase | same | ok | What is the default timeout for the requests.get call in requests 2.31? | In requests 2.31, what is the default timeout for a requests.get call? |  | agree |
| t13-07-16 | paraphrase | same | ok | What is the charging speed in watts of the OnePlus 12? | How many watts is the OnePlus 12's charging speed? |  | agree |
| t14-08-18 | paraphrase | same | ok | What is the price of the Logitech Mx Master 3 mouse at Best Buy? | At Best Buy, what does the Logitech Mx Master 3 mouse cost? |  | agree |
| t08-25-35 | time_unit | different | ok | What does the __init__ method do in a Python 3.8 class? | What does the __new__ method do in a Python 3.8 class? |  | agree |
| t16-05-6 | time_unit | different | ok | How many days does standard delivery from Best Buy take for a $400 TV? | How many hours does standard delivery from Best Buy take for a $400 TV? |  | agree - same fact in a different unit counts as different |
| t17-15-34 | time_unit | different | ok | How much does it cost to ship a return to Sears from Texas weighing 10 pounds? | How much does it cost to ship a return to Sears from Texas arriving in 3 days weighing 10 pounds? |  | agree - a delivery deadline can change the cost |
| t19-22-22 | time_unit | different | ok | How many multiple-choice questions are on the AP U.S. History exam and how long is that section in minutes? | How many multiple-choice questions are on the AP U.S. History exam and how long is that section in seconds? |  | agree - same fact in a different unit counts as different |

## Public datasets: label direction check

15 pairs per source and label from `public/review_sample.md` (git-ignored). In all three sources, label 1 pairs are paraphrases and label 0 pairs differ in meaning, so **no label direction is reversed**. Visible anomalies are the datasets' known label noise, not loading errors:

- QQP: `qqp_test-10459` (label 1, but B drops "for practice my English"), `qqp_test-6335` (label 1, but one asks about oneself, the other about helping someone else), `qqp_test-10384` (label 1, opposite stance), `qqp_test-9539` (label 0, near-identical meaning).
- PAWS: none in the sample.
- PAWS-X zh: translation noise, e.g. `pawsx_zh_test-85` (label 1, but the two translations give different names for the buyer) and `pawsx_zh_test-888` (label 1, names swapped by the translation).


---

# Round 2: regenerated `number` and `time_unit` hard negatives

After round 1, the `number` and `time_unit` hard negatives were regenerated for every anchor with a revised prompt and stricter rule checks (`regen_report_time_unit_number.md`), and 10 topics were added so the test set keeps at least 1,000 hard negatives (`generation_report_append.md`). The regeneration prompt asks the model for a short answer to both questions; those answers are used only to filter out negatives whose answer does not change and as an audit trail, and do not guarantee that a label is correct.

Round 2 sample: `review_sample_round2_time_unit_number.md` (50 pairs per category). It was reviewed blind in the same way, with 20 paraphrase and 20 entity pairs mixed in as decoys so that the shuffled list was not made only of negatives. Decoys are reported but not counted in the category rates. Full record: `llm_review_round2.jsonl`.

## LLM review summary (round 2)

| Category | Pairs | ok | wrong | unsure | Label error rate (wrong / pairs) |
|---|---:|---:|---:|---:|---:|
| number | 50 | 31 | 2 | 17 | 4% |
| time_unit | 50 | 39 | 3 | 8 | 6% |
| paraphrase (decoy) | 20 | 20 | 0 | 0 | 0% |
| entity (decoy) | 20 | 17 | 0 | 3 | 0% |

Both regenerated categories are now under the 10% limit for `wrong`, but `number` still has many `unsure` pairs. Most unsure pairs fall into three groups:

- **Policy or how-to questions where the changed value may not matter**: a return policy for $200 vs $500, setting a 25- vs 45-minute reminder. In a how-to question the cached answer would contain the wrong constant.
- **Ill-formed negatives**: a product that does not exist (RTX 4091, "Go 8") or a false premise (a 1919 stock market crash). For a cache, a miss is still the right behavior, but the pair is not a natural user question.
- **Version or year swaps where the fact did not change** (Outlook 2019 vs 2021 attachment limit).

## Round 2, LLM verdict: wrong (5)

| ID | Category | Label | LLM verdict | A | B | LLM reason | You (agree / disagree) |
|---|---|---|---|---|---|---|---|
| t07-09-1 | number | different | wrong | How long does a landlord in Massachusetts have to return a $1,200 security deposit? | How long does a landlord in Massachusetts have to return a $2,400 security deposit? | Massachusetts' 30-day deadline for returning a security deposit does not depend on the amount. | agree |
| t17-04-37 | number | different | wrong | What is the phone number for Costco customer service open on Sunday at 9 am? | What is the phone number for Costco customer service open on Sunday at 7 am? | Costco's customer service number does not depend on the hour. | agree |
| t05-15-44 | time_unit | different | wrong | Does Medicare Part B cover annual physicals for a 70-year-old in Arizona? | Does Medicare Part B cover annual physicals for an 80-year-old in Arizona? | Medicare Part B's coverage of annual wellness visits is the same at 70 and 80. | agree |
| t22-01-18 | time_unit | different | wrong | In what year did the Berlin Wall fall, ending its 28-year existence? | In what year did the Berlin Wall fall, ending its 38-year existence? | The answer is 1989 either way; "38-year" is only a false premise. | agree - B also rests on a false premise; drop |
| t39-08-47 | time_unit | different | wrong | How much does it cost to install a smart thermostat in a 1,200-square-foot apartment in Seattle? | How much does it cost to install a smart thermostat in a 4,000-square-foot apartment in Seattle? | The cost of installing a smart thermostat does not depend on the apartment's square footage. | agree (low confidence: a large home may need more than one thermostat) |

## Round 2, LLM verdict: unsure (28, decoys included)

| ID | Category | Label | LLM verdict | A | B | LLM reason | You (agree / disagree) |
|---|---|---|---|---|---|---|---|
| t01-17-14 | number | different | unsure | How many minutes should I simmer the tomato sauce for a 28-ounce can of tomatoes? | How many minutes should I simmer the tomato sauce for a 56-ounce can of tomatoes? | Simmering time is about the same for a 28- or 56-ounce can, so the answer may not change. | label wrong - same simmering time (low confidence) |
| t05-20-8 | number | different | unsure | What is the grace period for paying a life insurance premium after 30 days in Pennsylvania? | What is the grace period for paying a life insurance premium after 45 days in Pennsylvania? | Ill-posed question ("grace period ... after 30 days"). | drop - ill-posed question |
| t09-17-34 | number | different | unsure | How do I schedule a Go task to run every 5 minutes using the time package? | How do I schedule a Go task to run every 30 minutes using the time package? | A 5- or 30-minute schedule uses the same code with a different constant. | label ok - the cached code would contain the wrong interval |
| t14-01-25 | number | different | unsure | How many watts does the Nvidia RTX 4090 graphics card draw under full load? | How many watts does the Nvidia RTX 4091 graphics card draw under full load? | The RTX 4091 does not exist, so the negative is ill-formed. | drop - non-existent product |
| t14-05-2 | number | different | unsure | How much does the Corsair RM850x 850 watt power supply cost on Amazon? | How much does the Corsair RM851x 850 watt power supply cost on Amazon? | The Corsair RM851x does not exist, so the negative is ill-formed. | drop - non-existent product |
| t15-02-6 | number | different | unsure | What is the maximum file size for an attachment in Outlook 2021? | What is the maximum file size for an attachment in Outlook 2019? | Outlook 2019 and 2021 have the same attachment size limit (20 MB). | label wrong - same limit in both versions |
| t15-04-45 | number | different | unsure | How do I freeze the top 3 rows in an Excel spreadsheet? | How do I freeze the top 5 rows in an Excel spreadsheet? | Freezing the top 3 or 5 rows uses the same steps. | label ok - the cached steps name the wrong row to select |
| t15-06-21 | number | different | unsure | How do I set a 25-minute reminder in Google Calendar? | How do I set a 45-minute reminder in Google Calendar? | Setting a 25- or 45-minute reminder uses the same steps with a different number. | label ok - the cached answer would contain the wrong number |
| t15-23-16 | number | different | unsure | How do I set a 2-hour out-of-office reply in Outlook? | How do I set a 4-hour out-of-office reply in Outlook? | Setting a 2- or 4-hour out-of-office reply uses the same steps. | label ok - the cached answer would contain the wrong time range |
| t16-02-31 | number | different | unsure | Can I return a $300 tablet within 30 days if the box is opened? | Can I return a $300 tablet within 15 days if the box is opened? | Whether a return is allowed depends on the store's window, which neither question names. | drop - unanswerable without a store |
| t17-01-20 | number | different | unsure | Does Amazon charge a restocking fee on returns over $200 opened within 14 days? | Does Amazon charge a restocking fee on returns over $500 opened within 14 days? | Amazon's restocking fee policy does not normally depend on a $200 vs $500 threshold. | label wrong - policy does not depend on the amount |
| t17-06-36 | number | different | unsure | Does Zappos offer free return shipping on orders under $100 shipped to Alaska? | Does Zappos offer free return shipping on orders under $200 shipped to Alaska? | Zappos offers free returns regardless of the order amount, so the answer is likely the same. | label wrong - policy does not depend on the amount |
| t17-14-46 | number | different | unsure | Can I return 5 items at once to Old Navy if my receipt is from 25 days ago? | Can I return 8 items at once to Old Navy if my receipt is from 25 days ago? | Old Navy's return policy does not normally depend on returning 5 vs 8 items. | label wrong - policy does not depend on item count |
| t17-16-35 | number | different | unsure | Does Lowe's refund the delivery fee on a $500 appliance returned within 48 hours? | Does Lowe's refund the delivery fee on a $1,500 appliance returned within 48 hours? | Lowe's delivery fee refund policy does not normally depend on the appliance's price. | label wrong - policy does not depend on the price |
| t18-23-9 | number | different | unsure | How many weeks of summer break do students at the University of California, Berkeley get in 2026? | How many weeks of summer break do students at the University of California, Berkeley get in 2025? | Berkeley's summer break length is about the same in 2025 and 2026. | label wrong - about the same length (low confidence) |
| t21-18-42 | number | different | unsure | How many valence electrons does an oxygen atom with atomic number 8 have? | How many valence electrons does an oxygen atom with atomic number 9 have? | An oxygen atom cannot have atomic number 9, so the negative is ill-formed. | drop - false premise |
| t39-11-49 | number | different | unsure | What is the late payment fee on a utility bill in Texas if I pay 10 days after the due date? | What is the late payment fee on a utility bill in Texas if I pay 20 days after the due date? | Texas utility late fees are usually a fixed percentage regardless of 10 vs 20 days late. | label wrong - fixed one-time fee |
| t09-25-45 | time_unit | different | unsure | How do I limit a Go HTTP server to handle at most 100 concurrent requests? | How do I limit a Go HTTP server to handle at most 1000 concurrent requests? | Limiting to 100 or 1000 concurrent requests uses the same code with a different constant. | label ok - the cached code would contain the wrong limit |
| t10-11-10 | time_unit | different | unsure | How many concurrent connections does PostgreSQL 16 support with 4 GB of RAM? | How many concurrent connections does PostgreSQL 16 support with 40 GB of RAM? | PostgreSQL's default max_connections (100) does not depend on RAM; only tuning advice might differ. | label ok - the question asks for practical capacity, which depends on RAM |
| t12-01-38 | time_unit | different | unsure | How many failed login attempts does a Cisco ASA lock an account after by default in 2024? | How many failed login attempts does a Cisco ASA lock an account after by default in 2019? | The Cisco ASA's default lockout behavior is likely the same in 2019 and 2024. | label wrong - same default (low confidence) |
| t16-04-39 | time_unit | different | unsure | What is the discount code for 15% off orders above $100 this weekend? | What is the discount code for 10% off orders above $100 this weekend? | A discount code without a store is unanswerable either way. | drop - unanswerable without a store |
| t22-02-30 | time_unit | different | unsure | How many delegates signed the US Constitution in 1787? | How many delegates signed the US Constitution in 1788? | The Constitution was signed in 1787, not 1788; the negative rests on a false premise. | drop - false premise |
| t22-08-41 | time_unit | different | unsure | How many years did the Great Depression last after the 1929 stock market crash? | How many years did the Great Depression last after the 1919 stock market crash? | There was no 1919 stock market crash; the negative rests on a false premise. | drop - false premise |
| t29-04-0 | time_unit | different | unsure | What is the minimum opening deposit for a Capital One 360 Savings account in 2025? | What is the minimum opening deposit for a Capital One 360 Savings account in 2024? | The Capital One 360 Savings minimum opening deposit ($0) is the same in 2024 and 2025. | label wrong - same $0 minimum in both years |
| t33-13-24 | time_unit | different | unsure | What flash duration do I need to freeze a hummingbird's wings at 1/8000 second? | What flash duration do I need to freeze a hummingbird's wings at 1/80 second? | Ill-posed question (flash duration "at" a shutter speed); the answer may not change. | drop - ill-posed question |
| t01-08-d10 | entity (decoy) | different | unsure | How long do I marinate 2 pounds of flank steak in the refrigerator? | How long do I marinate 2 pounds of skirt steak in the refrigerator? | Marinating times for flank and skirt steak are about the same. | label wrong - about the same marinating time |
| t09-22-d13 | entity (decoy) | different | unsure | What is the time complexity in Big O notation of a HashMap lookup in Java 8? | What is the time complexity in Big O notation of a HashMap lookup in Go 8? | "Go 8" does not exist, so the negative is ill-formed (and a Go map lookup is also O(1) on average). | drop - non-existent version |
| t26-24-d7 | entity (decoy) | different | unsure | What is the depreciation rate of a new BMW 5 Series after 3 years? | What is the depreciation rate of a new Audi 5 Series after 3 years? | The "Audi 5 Series" does not exist, so the negative is ill-formed. | drop - non-existent product |

## Round 2, LLM verdict: ok (random 20 from number and time_unit, Python `random.Random(20261024).sample` over the ok pairs sorted by decoy flag, category, id)

| ID | Category | Label | LLM verdict | A | B | LLM reason | You (agree / disagree) |
|---|---|---|---|---|---|---|---|
| t02-03-19 | number | different | ok | Is it safe to take 2,000 IU of vitamin D every day for a year? | Is it safe to take 10,000 IU of vitamin D every day for a year? |  | agree - 10,000 IU exceeds the usual upper limit |
| t09-04-33 | number | different | ok | How do I install Go 1.22 on Ubuntu 22.04 using the apt package manager? | How do I install Go 1.21 on Ubuntu 22.04 using the apt package manager? |  | agree - the cached commands name the wrong version |
| t12-27-38 | number | different | ok | What is the maximum number of hosts a /24 subnet can have in IPv4? | What is the maximum number of hosts a /25 subnet can have in IPv4? |  | agree |
| t13-00-40 | number | different | ok | How much does it cost to replace the battery on an iPhone 13 in 2024? | How much does it cost to replace the battery on an iPhone 13 in 2023? |  | agree - the price changed during 2023 (low confidence) |
| t16-01-26 | number | different | ok | How much does 2-day shipping cost on orders under $50? | How much does 2-day shipping cost on orders under $30? |  | agree (low confidence: no store named) |
| t26-17-32 | number | different | ok | How much does it cost to insure a 2023 Subaru Forester for a 25-year-old driver? | How much does it cost to insure a 2023 Subaru Forester for a 40-year-old driver? |  | agree |
| t27-13-17 | number | different | ok | How many miles can a 2-year-old Husky run in a day safely? | How many miles can a 5-year-old Husky run in a day safely? |  | agree (low confidence) |
| t31-04-7 | number | different | ok | What is the average cost to install 200 square feet of vinyl flooring in Austin? | What is the average cost to install 1000 square feet of vinyl flooring in Austin? |  | agree |
| t32-03-48 | number | different | ok | How many cups of water should a 150-pound person drink per day? | How many cups of water should a 250-pound person drink per day? |  | agree |
| t01-05-25 | time_unit | different | ok | How much butter does a 2-layer carrot cake need? | How much butter does a 3-layer carrot cake need? |  | agree |
| t06-11-37 | time_unit | different | ok | How much is the 2024 standard mileage rate for business driving per mile? | How much is the 2024 standard mileage rate for business driving per kilometer? |  | agree - same fact in a different unit counts as different |
| t10-06-16 | time_unit | different | ok | How much does an Amazon RDS for PostgreSQL db.t3.medium instance cost per hour in us-east-1? | How much does an Amazon RDS for PostgreSQL db.t3.large instance cost per hour in us-east-1? |  | agree |
| t18-24-4 | time_unit | different | ok | What is the minimum ACT score for automatic admission to the University of Alabama for fall 2025? | What is the minimum ACT score for automatic admission to the University of Alabama for fall 2026? |  | disagree - the requirement is very likely the same in both years (low confidence) |
| t23-14-40 | time_unit | different | ok | How many countries are in the European Union in 2024? | How many countries were in the European Union in 2000? |  | agree - 27 vs 15 |
| t24-25-11 | time_unit | different | ok | What percentage of my income should I contribute to a 401k starting at age 25? | What percentage of my income should I contribute to a 401k starting at age 45? |  | agree |
| t25-09-8 | time_unit | different | ok | How much are closing costs on a $350,000 home in Phoenix, Arizona? | How much are closing costs on a $700,000 home in Phoenix, Arizona? |  | agree |
| t28-14-3 | time_unit | different | ok | How many days above 90 degrees does Dallas get on average in summer? | How many days above 90 degrees does Dallas get on average in winter? |  | agree |
| t30-03-27 | time_unit | different | ok | How deep should I plant tulip bulbs in zone 5? | How deep should I plant tulip bulbs in zone 9? |  | disagree - planting depth is the same in both zones (low confidence) |
| t33-02-34 | time_unit | different | ok | What shutter speed should I use to freeze a running dog at 200mm focal length? | What shutter speed should I use to freeze a running dog at 20mm focal length? |  | agree - focal length changes the recommended speed (low confidence) |
| t36-23-43 | time_unit | different | ok | What is the frequency in hertz of the lowest note on a standard 4-string bass? | What is the frequency in hertz of the lowest note on a standard 5-string bass? |  | agree - 41.2 Hz vs 30.9 Hz |