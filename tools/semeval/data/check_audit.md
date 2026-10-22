# Audit of the LLM well-formedness check (`check_cache/v3`)

50 questions the check flagged and 50 it did not flag were drawn at random (Python `random.Random(20261025)`, from the flagged and unflagged questions of the round 2 dataset), shuffled together, and judged **blind** by an LLM reviewer (Claude), without knowing which were flagged: is the question ill-formed (names something that does not exist, rests on a false premise, or is incoherent or unanswerable without unstated context)?

| | judged ill-formed | judged fine | unsure |
|---|---:|---:|---:|
| flagged (50) | 27 | 16 | 7 |
| not flagged (50) | 1 | 47 | 2 |

The check misses little (1 of 50 unflagged questions judged ill-formed) but over-flags (16 of 50 flagged questions judged fine), so every one of the 285 flags was then adjudicated (`check_adjudication.tsv`, not blind): 209 confirmed, 76 rejected. Only confirmed flags remove a question. One blind verdict is worth noting: two Sprint questions were judged fine, but Sprint merged into T-Mobile in 2020, so the check's "nonexistent" flag was arguably right; the blind verdict is reported as given.

| # | Question | Flagged as | Blind verdict | Reason |
|---|---|---|---|---|
| W001 | How do I add page numbers to a Word document in version 2019? | — | fine |  |
| W002 | How many replicas can a ScyllaDB 4.1 cluster support per data center? | nonexistent | fine | ScyllaDB 4.1 exists |
| W003 | How many terms did Franklin D. Roosevelt serve as US president before 1935? | false_premise | unsure | odd framing (FDR's first term began 1933), arguably answerable |
| W004 | How many BTUs does a garage heater need for a 100 square foot greenhouse? | false_premise | unsure | a garage heater for a greenhouse is odd but answerable |
| W005 | When the retention period is 7 days, what is the default for Docker container logs? | false_premise | ill-formed | incoherent |
| W006 | How many hours does it take to beat Elden Ring's main story on a second playthrough? | — | fine |  |
| W007 | In Seattle, how much does installing a smart thermostat cost for a 1,200-square-foot apartment? | — | fine |  |
| W008 | How many miles did Lewis and Clark travel on their expedition from 1804 to 1816? | false_premise | ill-formed | the expedition ended in 1806 |
| W009 | How long does it take to fly from Los Angeles to Tokyo in hours? | — | fine |  |
| W010 | What is the memory footprint in megabytes of a minimal Java binary built with version 1.22? | nonexistent | ill-formed | Java has no version 1.22 |
| W011 | How do I split a 100-page PDF into 10-page files? | — | fine |  |
| W012 | How many days does the monsoon season last in Mumbai from June to August? | — | unsure | the monsoon runs June to September; still answerable |
| W013 | How many days did the Battle of Kursk last from 1942 to 1943? | false_premise | ill-formed | the Battle of Kursk was in 1943 only |
| W014 | How many people died in the 1906 Los Angeles earthquake? | false_premise | ill-formed | the 1906 earthquake was in San Francisco |
| W015 | How much should I stretch for 10 minutes after a 5 mile walk? | unanswerable | ill-formed | incoherent |
| W016 | What is the monthly maintenance fee for a Chase Total Checking account in 2025? | — | fine |  |
| W017 | Before a marathon, should I eat 3 hours pre-race for how many hours? | unanswerable | ill-formed | incoherent |
| W018 | What is the average latency of a Java Spring Boot endpoint that calls a database with 50 connections in the pool? | unanswerable | fine |  |
| W019 | How much water should a 70 kg child drink per day in liters? | false_premise | fine |  |
| W020 | How many dimm slots does the Asus Prime Z791-A motherboard have? | nonexistent | ill-formed | the Asus Prime Z791-A does not exist |
| W021 | How many soldiers died at the Battle of Gettysburg over 5 days in 1863? | false_premise | ill-formed | Gettysburg lasted 3 days |
| W022 | What is the frequency in hertz of the A4 note on a guitar? | — | fine |  |
| W023 | What is the typical beats per minute for a march in a 4/4 time signature? | — | fine |  |
| W024 | How long do I marinate 2 pounds of flank steak in the freezer? | false_premise | fine |  |
| W025 | How do I run a Go 17 application in a Docker container with 2 GB of memory allocated? | nonexistent | ill-formed | Go 17 does not exist |
| W026 | How do I schedule a Java task to run every 5 minutes using the time package? | false_premise | unsure | Java with Go's time package is muddled |
| W027 | What is the maximum integer value supported by Python 3.11 on a 64-bit system? | false_premise | fine |  |
| W028 | What is the age limit to apply for a flight attendant role at Delta? | — | fine |  |
| W029 | How many gallons does the fuel tank of a 2024 Toyota Tacoma hold? | — | fine |  |
| W030 | On a machine with 8 CPU cores, how many goroutines can a single Go program spawn? | — | fine |  |
| W031 | How many GB of VRAM does the Nintendo Switch 2 use for game loading? | nonexistent | unsure | odd premise about Switch 2 VRAM |
| W032 | How many ounces does the iPhone 15 weigh? | — | fine |  |
| W033 | What is the CVSS 3.0 score threshold for a critical vulnerability? | — | fine |  |
| W034 | In Georgia, what penalty applies to driving without insurance for 6 months? | — | fine |  |
| W035 | Which maximum length of 63 characters applies to a Kubernetes label value? | false_premise | unsure | awkward but understandable paraphrase |
| W036 | How do I convert a Java int value of 1000000 to a string in Java 11? | — | fine |  |
| W037 | What was the duration in years of the Hundred Years' War fought between England and France? | — | fine |  |
| W038 | Which phone number gets me a human at Sprint regarding a $75 overcharge from last month? | nonexistent | fine |  |
| W039 | How many astronauts walked on the Moon during the Gemini program from 1969 to 1972? | false_premise | ill-formed | the Gemini program had no Moon landings |
| W040 | In feet, how deep is the Mariana Trench? | — | fine |  |
| W041 | Is it possible to paint my bathroom with 2 coats of paint in a single day? | — | fine |  |
| W042 | Does Microsoft 365 Business Starter include 30 GB of storage per user? | nonexistent | ill-formed | Microsoft 365 has no Business Starter plan |
| W043 | In summer, does the ferry from Seattle to Victoria run twice a day? | — | fine |  |
| W044 | In California, how much does a certified nursing assistant make per hour? | — | fine |  |
| W045 | How many Great Lakes are there in Africa? | false_premise | fine | the African Great Lakes exist |
| W046 | How much time is allowed for the essay section on the SAT in 2015? | false_premise | fine |  |
| W047 | What is the 0 to 60 mph time for the 2024 Chevrolet Camaro GT? | nonexistent | ill-formed | the 2024 Camaro has no GT trim |
| W048 | How much caffeine is in 1 cup of brewed coffee? | — | fine |  |
| W049 | How much is the child tax credit per child for tax year 2024? | — | fine |  |
| W050 | How do I merge two dictionaries in Python 3.8 with the union operator? | false_premise | ill-formed | the union operator arrived in Python 3.9 |
| W051 | How should 5 potted fig trees be overwintered in zone 7? | — | fine |  |
| W052 | What is the price of a 40-pound bag of cat litter from Arm & Hammer each month? | false_premise | ill-formed | incoherent (monthly price of one bag) |
| W053 | What is the price of the 64GB iPhone 15 with a 24-month installment plan? | nonexistent | ill-formed | the iPhone 15 has no 64 GB model |
| W054 | How many square feet is a typical 4-bedroom starter home in Nashville, Tennessee? | — | fine |  |
| W055 | What is the ground clearance in inches of the 2023 Ford Wrangler? | nonexistent | ill-formed | there is no Ford Wrangler |
| W056 | How many ATP molecules are produced from 2 glucose molecules during aerobic respiration? | — | fine |  |
| W057 | What is the typical wait time in weeks to see a dermatologist in Boston? | — | fine |  |
| W058 | Can I paint my kitchen with 2 coats of paint in one day? | — | fine |  |
| W059 | In Pennsylvania, is my landlord allowed to enter my apartment without notice for repairs? | — | fine |  |
| W060 | What is the default TTL for a DNS record in Amazon Route 53 when it is 600 seconds? | false_premise | ill-formed | incoherent |
| W061 | What would pet insurance run each month in Seattle for a Labrador that is 3 years old? | — | fine |  |
| W062 | What is the average lifespan of a French Bulldog kept indoors in a 1-bedroom apartment? | false_premise | fine |  |
| W063 | How many kilometers of coastline does Florida have? | — | fine |  |
| W064 | How many partitions can a single TimescaleDB 13 table have at most? | nonexistent | ill-formed | TimescaleDB 13 does not exist |
| W065 | How many indexes can a single IBM Db2 23c table have by default? | nonexistent | ill-formed | Db2 23c does not exist |
| W066 | What is the battery life in hours of the Steam Deck when playing Cyberpunk 2077? | — | fine |  |
| W067 | How many hours of 4K content does Netflix offer in the US in 2025? | — | fine |  |
| W068 | What number do I call to reach a human at Sprint about a $75 overcharge from last month? | nonexistent | fine |  |
| W069 | What is the density of freshwater at 20 degrees Celsius in grams per cubic centimeter? | — | fine |  |
| W070 | What's the cost to replace a roof on a 2,000-square-foot house in Minneapolis in 2025? | — | fine |  |
| W071 | How effective is the 2024 flu vaccine, in percent? | — | fine |  |
| W072 | What is the maximum number of hours allowed for the TOEFL iBT test? | unanswerable | fine |  |
| W073 | How many tables can a single DuckDB 3.40 database file contain at most? | nonexistent | ill-formed | DuckDB 3.40 does not exist |
| W074 | What is the discount code for 15% off orders above $100 this weekend? | unanswerable | ill-formed | unanswerable without a store |
| W075 | What is the wavelength of blue light with a frequency of 430 terahertz in nanometers? | false_premise | ill-formed | blue light is not at 430 THz |
| W076 | How many items can a Python 3.11 dictionary hold by default? | false_premise | unsure | Python dicts have no default size limit |
| W077 | How many players can join a single match in Fortnite Battle Royale on Mac? | — | unsure | Fortnite has not been available on Mac since 2020 |
| W078 | How long does it take to compile a Go project with 50 source files on a 4-core machine? | unanswerable | fine |  |
| W079 | How long is the warranty on a Google Pixel 8 in months? | — | fine |  |
| W080 | How do I rotate apache access logs every 7 days using logrotate? | — | fine |  |
| W081 | How many liters does the fuel tank of a 2023 Toyota Tacoma hold? | — | fine |  |
| W082 | How many megapixels is the main camera on the iPhone 16 Pro? | — | fine |  |
| W083 | What is the maximum resolution supported by the Acer Rog Swift 27 inch gaming monitor? | nonexistent | ill-formed | ROG Swift is an Asus line, not Acer |
| W084 | What is the battery life of the Lenovo ThinkPad X1 Carbon Gen 12 in hours? | nonexistent | fine |  |
| W085 | What is the compile time for a Go project with 500 source files on a 4-core machine? | unanswerable | fine |  |
| W086 | How many states were in the Confederate States in 1900? | false_premise | ill-formed | the Confederate States did not exist in 1900 |
| W087 | In 2024, how many countries are in the European Union? | — | fine |  |
| W088 | How many hours does the Razer Blade 15 laptop last on two charges? | false_premise | unsure | odd framing |
| W089 | How many days did the Berlin Missile Crisis last in October 1962? | nonexistent | ill-formed | there was no Berlin Missile Crisis |
| W090 | How many semesters of a foreign language are required to transfer to UCLA as a junior? | — | fine |  |
| W091 | Wayfair customer service replies within 2 business days at what email address? | — | ill-formed | incoherent |
| W092 | How often does PCI DSS 4.0 require external vulnerability scans? | — | fine |  |
| W093 | Before a first attempt at the MCAT, how many hours of preparation are recommended? | unanswerable | fine |  |
| W094 | Does USAA offer gap insurance for a 7-year-old car loan in Virginia? | false_premise | fine |  |
| W095 | How long should I rest between sets of 10 reps for endurance? | — | fine |  |
| W096 | How many days above 90 degrees does Dallas get on average in summer? | — | fine |  |
| W097 | What is the cost of a 3-month supply of insulin in Canada? | — | fine |  |
| W098 | At Target, how many days do I have to price-match a $600 TV? | — | fine |  |
| W099 | What is the number of vacation days a full-time Microsoft employee gets after 3 years? | — | fine |  |
| W100 | Which default port of 9090 does Prometheus use on a Linux host? | false_premise | ill-formed | incoherent |
