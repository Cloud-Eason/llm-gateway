# Human review sample (200 pairs, stratified by category, fixed seed)

Fill in the Verdict column: ✅ label correct / ❌ label wrong (the paraphrase actually means something different, or the hard negative actually has the same answer) / ❓ unsure.

## entity (should have a different answer)

| # | Anchor | Compared question | Verdict |
|---|---|---|---|
| t24-23-0 | What is the starting salary for an entry-level nurse at Kaiser Permanente? | What is the starting salary for an entry-level nurse at Sutter Health? |  |
| t06-13-1 | How much is the 2024 HSA contribution limit for a family? | How much is the 2024 FSA contribution limit for a family? |  |
| t26-05-2 | How often should I change the oil in a 2020 Subaru Outback? | How often should I change the oil in a 2020 Toyota Outback? |  |
| t00-01-3 | What is the cheapest flight from Chicago to Denver in the first week of March? | What is the cheapest flight from Chicago to Seattle in the first week of March? |  |
| t17-06-4 | Does Zappos offer free return shipping on orders under $100 shipped to Alaska? | Does Zappos offer free return shipping on orders under $100 shipped to Hawaii? |  |
| t19-21-5 | What is the minimum TOEFL iBT score required for a student visa to study in Australia in 2026? | What is the minimum TOEFL iBT score required for a student visa to study in Canada in 2026? |  |
| t08-06-6 | How do I install the requests library version 2.28 with pip? | How do I install the numpy library version 2.28 with pip? |  |
| t15-12-7 | Does Zoom Pro allow meetings longer than 30 hours? | Does Zoom Business allow meetings longer than 30 hours? |  |
| t00-15-8 | Does the Glacier National Park shuttle run every 15 minutes in July? | Does the Yellowstone National Park shuttle run every 15 minutes in July? |  |
| t13-03-9 | What is the screen refresh rate in hertz of the OnePlus 11? | What is the screen refresh rate in hertz of the OnePlus 12? |  |
| t00-04-10 | Can I bring a 22-inch carry-on bag on a Delta flight to Atlanta? | Can I bring a 22-inch carry-on bag on a United flight to Atlanta? |  |
| t25-15-11 | How much is homeowners insurance per year for a $300,000 house in Houston, Texas? | How much is homeowners insurance per year for a $300,000 house in Dallas, Texas? |  |
| t01-09-12 | How many teaspoons of baking powder go in 2 cups of all-purpose flour? | How many teaspoons of baking soda go in 2 cups of all-purpose flour? |  |
| t29-15-13 | How much is the balance transfer fee on the Discover it card in 2025? | How much is the balance transfer fee on the Chase Slate Edge card in 2025? |  |
| t28-10-14 | How many inches of rain did Houston get during Hurricane Harvey in 2017? | How many inches of rain did New Orleans get during Hurricane Harvey in 2017? |  |
| t17-22-15 | Does Petco allow returns of opened dog food bought 10 days ago for store credit only? | Does PetSmart allow returns of opened dog food bought 10 days ago for store credit only? |  |
| t13-00-16 | How much does it cost to replace the battery on an iPhone 13 in 2024? | How much does it cost to replace the battery on an iPhone 14 in 2024? |  |
| t05-04-17 | What is the minimum liability coverage required for drivers in California as of 2024? | What is the minimum liability coverage required for drivers in Nevada as of 2024? |  |
| t11-02-18 | How do I rotate nginx access logs every 7 days using logrotate? | How do I rotate apache access logs every 7 days using logrotate? |  |
| t11-15-19 | What is the maximum number of replicas per deployment in Kubernetes 1.27, set to 100? | What is the maximum number of replicas per deployment in Kubernetes 1.29, set to 100? |  |
| t19-23-20 | What is the lowest possible score on the SAT and what percentile does a 1200 fall in for 2025? | What is the lowest possible score on the ACT and what percentile does a 1200 fall in for 2025? |  |
| t23-07-21 | What is the highest temperature ever recorded in Death Valley? | What is the highest temperature ever recorded in Las Vegas? |  |
| t20-13-22 | Convert 98.6 degrees Fahrenheit to Celsius. | Convert 98.6 degrees Fahrenheit to Kelvin. |  |
| t19-17-23 | What is the 75th percentile SAT score for engineering majors at MIT in 2025? | What is the 75th percentile SAT score for engineering majors at Caltech in 2025? |  |
| t04-00-24 | What is the maximum 401(k) contribution limit for 2024 if I am under 50? | What is the maximum IRA contribution limit for 2024 if I am under 50? |  |
| t22-02-25 | How many delegates signed the US Constitution in 1787? | How many delegates signed the US Bill of Rights in 1787? |  |
| t29-12-26 | What is the foreign transaction fee on the Capital One Venture card in 2025? | What is the foreign transaction fee on the Chase Sapphire Preferred card in 2025? |  |
| t23-12-27 | How many active volcanoes are there in Iceland in 2024? | How many active volcanoes are there in Japan in 2024? |  |
| t29-08-28 | What is the maximum FDIC insurance amount per depositor at a single bank in 2025? | What is the maximum NCUA insurance amount per depositor at a single credit union in 2025? |  |
| t03-01-29 | What is a good 5K training plan for a beginner over 8 weeks? | What is a good 10K training plan for a beginner over 8 weeks? |  |
| t06-24-30 | What is the 2024 tax rate on long-term capital gains for someone earning $40,000? | What is the 2024 tax rate on short-term capital gains for someone earning $40,000? |  |
| t11-10-31 | How do I set up a reverse proxy for port 8080 with nginx on Ubuntu 20.04? | How do I set up a reverse proxy for port 8080 with haproxy on Ubuntu 20.04? |  |
| t12-09-32 | How many rounds does SHA-256 perform on each 512-bit block? | How many rounds does SHA-512 perform on each 512-bit block? |  |
| t02-22-33 | How many milligrams of sodium should a 50-year-old with hypertension limit per day? | How many milligrams of sodium should a 50-year-old with diabetes limit per day? |  |
| t06-10-34 | What is the 2024 tax rate for qualified dividends for someone in the 22% bracket? | What is the 2024 tax rate for ordinary dividends for someone in the 22% bracket? |  |
| t15-19-35 | How do I create a 15-second slideshow in PowerPoint? | How do I create a 15-second slideshow in Keynote? |  |
| t09-09-36 | How many threads does the Java virtual machine create by default on a 4-core CPU? | How many threads does the Go virtual machine create by default on a 4-core CPU? |  |
| t11-24-37 | How do I set the maximum upload size to 50 MB in nginx on Ubuntu 18.04? | How do I set the maximum upload size to 50 MB in apache on Ubuntu 18.04? |  |
| t18-10-38 | What is the minimum word count for a 5000-word dissertation chapter due in April? | What is the minimum word count for a 5000-word thesis chapter due in April? |  |
| t00-12-39 | How crowded is the Tokyo subway during rush hour at 8 AM on weekdays? | How crowded is the Osaka subway during rush hour at 8 AM on weekdays? |  |
| t28-19-40 | What is the heat index forecast for Dallas on July 20 at noon? | What is the heat index forecast for Fort Worth on July 20 at noon? |  |
| t09-06-41 | How do I convert a Java long value of 1000000 to a string in Java 11? | How do I convert a Java int value of 1000000 to a string in Java 11? |  |
| t12-19-42 | How many bytes is the AES block size used in WPA2 encryption? | How many bytes is the AES block size used in WPA3 encryption? |  |
| t26-10-43 | What is the estimated annual fuel cost for a 2022 Hyundai Elantra? | What is the estimated annual fuel cost for a 2022 Kia Elantra? |  |
| t25-16-44 | What is the maximum loan-to-value ratio for a jumbo mortgage on a $1,200,000 home in California in 2025? | What is the maximum loan-to-value ratio for a jumbo mortgage on a $1,200,000 home in Nevada in 2025? |  |
| t05-09-45 | Does homeowners insurance cover roof damage from hail up to $10,000 in Colorado? | Does homeowners insurance cover roof damage from hail up to $10,000 in Kansas? |  |
| t08-14-46 | How do I round a float to 2 decimal places in Python 3.10? | How do I round a float to 2 decimal places in Python 3.9? |  |
| t25-14-47 | What is the minimum lease term for a 2-bedroom apartment in Washington, DC under the standard rental agreement? | What is the minimum lease term for a 2-bedroom apartment in Baltimore under the standard rental agreement? |  |
| t29-10-48 | What credit score do I need to qualify for a Citi Double Cash card in 2025? | What credit score do I need to qualify for a Chase Freedom Unlimited card in 2025? |  |
| t07-00-49 | What is the statute of limitations for filing a small claims case in California for $1,500? | What is the statute of limitations for filing a small claims case in Texas for $1,500? |  |

## number (should have a different answer)

| # | Anchor | Compared question | Verdict |
|---|---|---|---|
| t02-22-0 | How many milligrams of sodium should a 50-year-old with hypertension limit per day? | How many milligrams of sodium should a 70-year-old with hypertension limit per day? |  |
| t17-14-1 | Can I return 5 items at once to Old Navy if my receipt is from 25 days ago? | Can I return 8 items at once to Old Navy if my receipt is from 25 days ago? |  |
| t17-04-2 | What is the phone number for Costco customer service open on Sunday at 9 am? | What is the phone number for Costco customer service open on Sunday at 7 am? |  |
| t20-16-3 | If a loan of $5,000 has a 6% annual interest rate, how much interest is paid in one year? | If a loan of $8,000 has a 6% annual interest rate, how much interest is paid in one year? |  |
| t19-02-4 | What is a good score on the PSAT for an 11th grader aiming for National Merit in 2026? | What is a good score on the PSAT for a 9th grader aiming for National Merit in 2026? |  |
| t14-04-5 | What is the base clock speed of the Intel Core i9 13900k in gigahertz? | What is the base clock speed of the Intel Core i9 12900k in gigahertz? |  |
| t12-05-6 | What is the CVSS 3.1 score threshold for a critical vulnerability? | What is the CVSS 4.0 score threshold for a critical vulnerability? |  |
| t06-00-7 | How much is the child tax credit per child for tax year 2024? | How much is the child tax credit per child for tax year 2023? |  |
| t13-14-8 | What is the monthly payment for an iPhone 15 on a 36-month plan at Verizon? | What is the monthly payment for an iPhone 15 on a 24-month plan at Verizon? |  |
| t13-15-9 | How many nits is the peak brightness of the Samsung Galaxy S24 display? | What is the peak brightness in nits of the Samsung Galaxy S23 display? |  |
| t26-10-10 | What is the estimated annual fuel cost for a 2022 Hyundai Elantra? | What is the estimated annual fuel cost for a 2017 Hyundai Elantra? |  |
| t06-24-11 | What is the 2024 tax rate on long-term capital gains for someone earning $40,000? | What is the 2024 tax rate on long-term capital gains for someone earning $60,000? |  |
| t20-09-12 | How many liters are in 3 gallons? | How many liters are in 5 gallons? |  |
| t08-13-13 | What is the size limit for an HTTP request body in FastAPI 0.100? | What is the size limit for an HTTP request body in FastAPI 0.101? |  |
| t09-20-14 | What is the recommended number of threads for a Java ForkJoinPool on a machine with 12 cores? | What is the recommended number of threads for a Java ForkJoinPool on a machine with 24 cores? |  |
| t07-03-15 | Do I need a permit to build a 6-foot fence in my backyard in Denver? | Do I need a permit to build a 10-foot fence in my backyard in Denver? |  |
| t22-18-16 | How many years did the Vietnam War last for the United States from 1965 to 1973? | How many years did the Vietnam War last for the United States from 1965 to 1983? |  |
| t22-26-17 | How many colonists died during the winter at Valley Forge in 1777? | How many colonists died during the winter at Valley Forge in 1787? |  |
| t17-03-18 | Can I exchange a $50 gift card from Best Buy for a different item after 45 days? | Can I exchange a $150 gift card from Best Buy for a different item after 45 days? |  |
| t21-01-19 | How many calories are in 250 grams of cooked white rice? | How many calories are in 500 grams of cooked white rice? |  |
| t01-17-20 | How many minutes should I simmer the tomato sauce for a 28-ounce can of tomatoes? | How many minutes should I simmer the tomato sauce for a 14-ounce can of tomatoes? |  |
| t06-22-21 | What is the 2024 dollar limit for deducting charitable contributions for a married couple? | What is the 2023 dollar limit for deducting charitable contributions for a married couple? |  |
| t18-00-22 | What GPA do I need to keep my scholarship at Ohio State University for the 2025 fall semester? | What GPA do I need to keep my scholarship at Ohio State University for the 2026 fall semester? |  |
| t06-04-23 | What is the deadline to file federal taxes in the US in 2025? | What is the deadline to file federal taxes in the US in 2027? |  |
| t25-05-24 | How much does a home inspection typically cost for a 2,500-square-foot house in Denver? | How much does a home inspection typically cost for a 3,500-square-foot house in Denver? |  |
| t13-18-25 | What is the water resistance rating in meters for the Samsung Galaxy S23? | What is the water resistance rating in meters for the Samsung Galaxy S22? |  |
| t01-16-26 | How much salt should I add to 4 quarts of pasta water? | How much salt should I add to 2 quarts of pasta water? |  |
| t15-19-27 | How do I create a 15-second slideshow in PowerPoint? | How do I create a 30-second slideshow in PowerPoint? |  |
| t06-10-28 | What is the 2024 tax rate for qualified dividends for someone in the 22% bracket? | What is the 2024 tax rate for qualified dividends for someone in the 24% bracket? |  |
| t27-07-29 | What size crate does a 30-pound Corgi need for a 4-hour car trip? | What size crate does a 40-pound Corgi need for a 4-hour car trip? |  |
| t16-08-30 | How much is sales tax on a $250 order shipped to California? | How much is sales tax on a $500 order shipped to California? |  |
| t18-13-31 | How many books can I borrow from the Yale University library at one time for 14 days? | How many books can I borrow from the Yale University library at one time for 21 days? |  |
| t00-15-32 | Does the Glacier National Park shuttle run every 15 minutes in July? | Does the Glacier National Park shuttle run every 30 minutes in July? |  |
| t13-13-33 | How many inches is the display on the iPhone 15 Pro Max? | How many inches is the display on the iPhone 14 Pro Max? |  |
| t14-15-34 | How much does the Apple Mac Mini M2 with 16gb of RAM cost? | How much does the Apple Mac Mini M2 with 8gb of RAM cost? |  |
| t10-20-35 | What is the maximum key length in bytes for a MySQL 8.0 InnoDB index? | What is the maximum key length in bytes for a MySQL 5.7 InnoDB index? |  |
| t01-15-36 | How many slices does a 10-inch pizza cut into? | How many slices does a 14-inch pizza cut into? |  |
| t27-16-37 | How much does microchipping a 12-week-old kitten cost at a Banfield clinic? | How much does microchipping a 16-week-old kitten cost at a Banfield clinic? |  |
| t24-09-38 | How many job applications should I send per week to land a role in 3 months? | How many job applications should I send per week to land a role in 6 months? |  |
| t21-05-39 | What is the density of seawater at 20 degrees Celsius in grams per cubic centimeter? | What is the density of seawater at 30 degrees Celsius in grams per cubic centimeter? |  |
| t05-06-40 | Can I add a 16-year-old teen driver to my Geico policy without raising my rate by more than 50%? | Can I add a 17-year-old teen driver to my Geico policy without raising my rate by more than 50%? |  |
| t08-09-41 | What is the difference between a list and a tuple in Python 3.11? | What is the difference between a list and a tuple in Python 3.10? |  |
| t17-12-42 | Does Nordstrom Rack accept returns without a receipt for items under $75 after 90 days? | Does Nordstrom Rack accept returns without a receipt for items under $50 after 90 days? |  |
| t01-23-43 | How many minutes should I steam 1 pound of broccoli? | How many minutes should I steam 2 pounds of broccoli? |  |
| t13-05-44 | How long is the warranty on a Google Pixel 7 in months? | How long is the warranty on a Google Pixel 6 in months? |  |
| t12-00-45 | What is the maximum password length allowed on Windows Server 2022? | What is the maximum password length allowed on Windows Server 2025? |  |
| t15-21-46 | How do I export a 30-slide Google Slides deck as PDF? | How do I export a 50-slide Google Slides deck as PDF? |  |
| t10-09-47 | How many shards can a single MongoDB 7 cluster hold across 3 data centers? | How many shards can a single MongoDB 7 cluster hold across 5 data centers? |  |
| t18-21-48 | How many credits is a 12-week internship worth in the business program at Boston College? | How many credits is an 8-week internship worth in the business program at Boston College? |  |
| t16-06-49 | Can I use a $10 coupon on clearance items priced under $40? | Can I use a $25 coupon on clearance items priced under $40? |  |

## paraphrase (should mean exactly the same)

| # | Anchor | Compared question | Verdict |
|---|---|---|---|
| t01-22-0 | How many ounces of chocolate chips go into 24 brownies? | For 24 brownies, how many ounces of chocolate chips are needed? |  |
| t17-07-1 | Can I get a price adjustment from Home Depot on an item bought 15 days ago that dropped $40? | An item I bought 15 days ago at Home Depot dropped $40, so can I get a price adjustment? |  |
| t22-23-2 | How many days did the Battle of Stalingrad last from 1942 to 1943? | The Battle of Stalingrad lasted how many days from 1942 to 1943? |  |
| t00-14-3 | What is the toll cost to drive from New Jersey to Philadelphia using the turnpike? | How much are the turnpike tolls to drive from New Jersey to Philadelphia? |  |
| t15-24-4 | Does Google Workspace Business Starter include 30 GB of storage per user? | Is 30 GB of storage per user included in Google Workspace Business Starter? |  |
| t04-08-5 | What is the average annual return of the S&P 500 over the last 10 years? | Over the past 10 years, what has the S&P 500 averaged annually in returns? |  |
| t04-18-6 | What is the maximum Social Security benefit at full retirement age in 2024? | In 2024, what is the highest Social Security benefit someone can get at full retirement age? |  |
| t12-14-7 | What is the minimum TLS version required by PCI DSS 4.0 as of 2024? | Which TLS version at minimum does PCI DSS 4.0 require as of 2024? |  |
| t11-21-8 | What is the default number of worker processes for nginx when set to 4? | For nginx, what default number of worker processes of 4 applies? |  |
| t15-24-9 | Does Google Workspace Business Starter include 30 GB of storage per user? | Does Google Workspace Business Starter give each user 30 GB of storage? |  |
| t20-18-10 | A map scale says 1 inch equals 50 miles. How far apart are two cities that are 3.5 inches apart on the map? | If 1 inch on a map represents 50 miles, how far apart are cities 3.5 inches apart? |  |
| t25-14-11 | What is the minimum lease term for a 2-bedroom apartment in Washington, DC under the standard rental agreement? | For a 2-bedroom apartment in Washington, DC, what minimum lease term does the standard rental agreement require? |  |
| t14-05-12 | How much does the Corsair RM850x 850 watt power supply cost on Amazon? | On Amazon, what does the Corsair RM850x 850 watt power supply cost? |  |
| t01-12-13 | How many grams of sugar are in a 9-by-13-inch sheet cake? | In a 9-by-13-inch sheet cake, how many grams of sugar are there? |  |
| t29-13-14 | How many business days does a Bank of America mobile check deposit take to post in 2025? | In 2025, how long in business days does a Bank of America mobile check deposit take to post? |  |
| t26-18-15 | What is the cargo space in cubic feet behind the second row of a 2024 Honda CR-V? | How many cubic feet of cargo space does a 2024 Honda CR-V have behind the second row? |  |
| t13-07-16 | What is the charging speed in watts of the OnePlus 12? | How many watts is the OnePlus 12's charging speed? |  |
| t01-07-17 | How many ounces of cream cheese are in a 9-inch cheesecake recipe? | In a 9-inch cheesecake recipe, how many ounces of cream cheese are there? |  |
| t14-08-18 | What is the price of the Logitech Mx Master 3 mouse at Best Buy? | At Best Buy, what does the Logitech Mx Master 3 mouse cost? |  |
| t10-05-19 | What is the default isolation level in SQL Server 2022 for read transactions? | Which isolation level is the default in SQL Server 2022 when reading transactions? |  |
| t00-12-20 | How crowded is the Tokyo subway during rush hour at 8 AM on weekdays? | During weekday rush hour at 8 AM, how crowded does the Tokyo subway get? |  |
| t04-24-21 | What is the average rent for a 1-bedroom apartment in Austin, Texas? | What does a 1-bedroom apartment in Austin, Texas average in rent? |  |
| t23-01-22 | What is the population of Tokyo in 2024? | In 2024, what is Tokyo's population? |  |
| t21-07-23 | What is the pH of a 0.1 molar solution of hydrochloric acid at 25 degrees Celsius? | For a 0.1 molar solution of hydrochloric acid at 25 degrees Celsius, what is the pH? |  |
| t11-15-24 | What is the maximum number of replicas per deployment in Kubernetes 1.27, set to 100? | In Kubernetes 1.27, when set to 100, what is the maximum number of replicas per deployment? |  |
| t19-04-25 | How many times can I take the SAT in a single school year? | In one school year, how many times am I allowed to take the SAT? |  |
| t08-08-26 | How do I read a 500 MB CSV file in chunks with pandas 2.0? | What is the way to read a 500 MB CSV file in chunks using pandas 2.0? |  |
| t15-09-27 | How do I convert a 20-page PDF to Word for free? | What's the free way to turn a 20-page PDF into Word? |  |
| t16-23-28 | What's the maximum quantity of 3 items per customer for a $25 sale item? | How many items per customer, maximum 3, can I buy of a $25 sale item? |  |
| t24-22-29 | How many working days does it take for a background check at the FBI? | What is the number of working days a background check takes at the FBI? |  |
| t02-10-30 | What is the average cost of an MRI scan without insurance in the United States? | What do people in the United States pay on average for an MRI scan without insurance? |  |
| t20-10-31 | A shirt costs $25 and is 20% off. What is the sale price? | If a shirt costs $25 and has a 20% discount, what is the sale price? |  |
| t08-15-32 | What is the default timeout for the requests.get call in requests 2.31? | In requests 2.31, what is the default timeout for a requests.get call? |  |
| t27-02-33 | What is the average lifespan of a French Bulldog kept indoors in a 2-bedroom apartment? | For a French Bulldog kept indoors in a 2-bedroom apartment, what is the average lifespan? |  |
| t02-17-34 | What is the recommended distance in feet for social distancing during flu season? | During flu season, what social distancing distance in feet is recommended? |  |
| t11-19-35 | What is the maximum size of an S3 object, which is 5 TB, in Amazon S3? | Which maximum S3 object size of 5 TB does Amazon S3 allow? |  |
| t28-08-36 | What is the average annual snowfall in Buffalo in inches over 30 years? | Over 30 years, what is Buffalo's average annual snowfall in inches? |  |
| t12-07-37 | How many days does GDPR require a company to report a data breach within? | Within how many days does GDPR require a company to report a data breach? |  |
| t04-09-38 | How much will a $20,000 car loan cost me in total at 7% interest over 5 years? | What's the total cost of a $20,000 car loan at 7% interest across 5 years? |  |
| t27-18-39 | What is the average weight of a 4-month-old Maine Coon kitten in pounds? | In pounds, what is the average weight of a 4-month-old Maine Coon kitten? |  |
| t07-08-40 | Can my employer in Washington withhold my final paycheck for 14 days? | In Washington, is my employer allowed to hold my final paycheck for 14 days? |  |
| t20-17-41 | What is the square root of 144? | Which number times itself equals 144? |  |
| t23-05-42 | How many countries border Germany in 2024? | In 2024, how many countries border Germany? |  |
| t11-05-43 | What is the recommended swap size for a Linux server with 8 GB of RAM? | How large should the swap be on a Linux server that has 8 GB of RAM? |  |
| t25-14-44 | What is the minimum lease term for a 2-bedroom apartment in Washington, DC under the standard rental agreement? | Under the standard rental agreement in Washington, DC, what's the minimum lease term for a 2-bedroom apartment? |  |
| t03-18-45 | What is a good golf club for a 10 handicap player under $500? | Under $500, what golf club is good for a 10 handicap player? |  |
| t10-13-46 | How much storage in gigabytes does Amazon DynamoDB charge for 25 GB of data per month? | For 25 GB of data per month, how much storage in gigabytes does Amazon DynamoDB charge? |  |
| t11-11-47 | What is the default retention period for Docker container logs, set to 7 days? | Docker container logs have what default retention period of 7 days? |  |
| t06-23-48 | How many years does the IRS require records to be kept for a home sale in the US? | In the US, how many years must records for a home sale be kept for the IRS? |  |
| t07-04-49 | What is the minimum age to work part-time in Ohio without a work permit? | In Ohio, how old must you be to work part-time without a work permit? |  |

## time_unit (should have a different answer)

| # | Anchor | Compared question | Verdict |
|---|---|---|---|
| t10-08-0 | What is the default page size in kilobytes for a PostgreSQL 16 database? | What is the default page size in bytes for a PostgreSQL 16 database? |  |
| t12-03-1 | How long does NIST recommend passwords be under SP 800-63B from 2017? | How long does NIST recommend passwords be under SP 800-63B in characters? |  |
| t20-05-2 | What is 15% of 200? | What is 15% of 2,000? |  |
| t18-21-3 | How many credits is a 12-week internship worth in the business program at Boston College? | How many credits is a 12-month internship worth in the business program at Boston College? |  |
| t01-13-4 | How long should I knead bread dough for a 1-pound loaf? | How long should I knead bread dough for a 500-gram loaf? |  |
| t25-01-5 | How much rent can a landlord charge for a 2-bedroom apartment in San Francisco under rent control in 2025? | How much rent can a landlord charge for a 2-bedroom apartment in San Francisco under rent control in 2026? |  |
| t16-05-6 | How many days does standard delivery from Best Buy take for a $400 TV? | How many hours does standard delivery from Best Buy take for a $400 TV? |  |
| t26-16-7 | What is the warranty coverage in years for the 2024 Kia Telluride? | What is the warranty coverage in miles for the 2024 Kia Telluride? |  |
| t28-23-8 | What is the average snowfall in Salt Lake City in December in inches? | What is the average snowfall in Salt Lake City in December in centimeters? |  |
| t10-22-9 | How many read replicas can Amazon Aurora PostgreSQL 15 have per cluster? | How many read replicas can Amazon Aurora PostgreSQL 15 have per region? |  |
| t03-12-10 | What pace per mile should I run to finish a half marathon in 2 hours? | What pace per kilometer should I run to finish a half marathon in 2 hours? |  |
| t06-03-11 | What is the 2024 federal tax bracket for a single filer earning $50,000? | What is the 2023 federal tax bracket for a single filer earning $50,000? |  |
| t13-05-12 | How long is the warranty on a Google Pixel 7 in months? | How long is the warranty on a Google Pixel 7 in years? |  |
| t23-23-13 | What is the deepest lake in the world by depth in feet? | What is the deepest lake in the world by depth in meters? |  |
| t14-24-14 | What is the peak brightness of the Samsung Odyssey Neo G9 monitor in nits? | What is the peak brightness of the Samsung Odyssey Neo G9 monitor in candelas per square meter? |  |
| t18-03-15 | How many hours per week should I study for the SAT to raise my score by 100 points in 3 months? | How many hours per week should I study for the SAT to raise my score by 100 points in 6 months? |  |
| t17-21-16 | What number do I call to reach a human at Sprint about a $75 overcharge from last month? | What number do I call to reach a human at Sprint about a $75 overcharge from two months ago? |  |
| t21-13-17 | What is the freezing point of mercury in degrees Celsius at 1 atmosphere? | What is the freezing point of mercury in degrees Fahrenheit at 1 atmosphere? |  |
| t29-15-18 | How much is the balance transfer fee on the Discover it card in 2025? | How much is the balance transfer fee on the Discover it card in 2023? |  |
| t28-18-19 | How many inches of rain does London get on average in October? | How many millimeters of rain does London get on average in October? |  |
| t11-16-20 | How do I set the JVM heap size to 2 GB for a Tomcat service on Ubuntu 22.04? | How do I set the JVM heap size to 2 GB for a Tomcat service on Ubuntu 22.04 for 30 days? |  |
| t25-16-21 | What is the maximum loan-to-value ratio for a jumbo mortgage on a $1,200,000 home in California in 2025? | What is the maximum loan-to-value ratio for a jumbo mortgage on a $1,200,000 home in California in 2026? |  |
| t19-22-22 | How many multiple-choice questions are on the AP U.S. History exam and how long is that section in minutes? | How many multiple-choice questions are on the AP U.S. History exam and how long is that section in seconds? |  |
| t23-06-23 | How deep is the Mariana Trench in feet? | How deep is the Mariana Trench in meters? |  |
| t15-00-24 | How do I add page numbers to a Word document in version 2019? | How do I add page numbers to a Word document in version 2019 after 30 pages? |  |
| t13-01-25 | What is the trade-in value of a Samsung Galaxy S22 in 2025? | What is the trade-in value of a Samsung Galaxy S22 in 2026? |  |
| t06-09-26 | How many days do I have to respond to an IRS notice in 2024? | How many weeks do I have to respond to an IRS notice in 2024? |  |
| t23-12-27 | How many active volcanoes are there in Iceland in 2024? | How many active volcanoes are there in Iceland in 2020? |  |
| t20-11-28 | What is 2 to the power of 10? | What is 3 to the power of 10? |  |
| t24-08-29 | What is the maximum 401k match percentage offered by IBM to new hires? | What is the maximum 401k match percentage offered by IBM to new hires per month? |  |
| t15-24-30 | Does Google Workspace Business Starter include 30 GB of storage per user? | Does Google Workspace Business Starter include 30 GB of storage per user per month? |  |
| t00-19-31 | How many stops does the train from Rome to Florence make on a Sunday? | How many stops does the train from Rome to Florence make on a weekday? |  |
| t08-18-32 | How do I fix a UnicodeDecodeError when reading a UTF-8 file in Python 3.10? | How do I fix a UnicodeEncodeError when reading a UTF-8 file in Python 3.10? |  |
| t04-17-33 | How much does it cost to open a Roth IRA with a $1,000 initial deposit at Fidelity? | How much does it cost to open a Roth IRA with a $1,000 initial monthly deposit at Fidelity? |  |
| t17-15-34 | How much does it cost to ship a return to Sears from Texas weighing 10 pounds? | How much does it cost to ship a return to Sears from Texas arriving in 3 days weighing 10 pounds? |  |
| t08-25-35 | What does the __init__ method do in a Python 3.8 class? | What does the __new__ method do in a Python 3.8 class? |  |
| t02-13-36 | What is the typical recovery time in weeks after a knee replacement? | What is the typical recovery time in days after a knee replacement? |  |
| t14-01-37 | How many watts does the Nvidia RTX 4090 graphics card draw under full load? | How many watts does the Nvidia RTX 4090 graphics card draw under idle load? |  |
| t23-21-38 | What is the average temperature in Cairo in July in Fahrenheit? | What is the average temperature in Cairo in July in Celsius? |  |
| t00-16-39 | How much is a taxi from Heathrow Terminal 5 to central London at night? | How much is a taxi from Heathrow Terminal 5 to central London during the day? |  |
| t21-03-40 | How fast does light travel through a vacuum in kilometers per second? | How fast does light travel through a vacuum in miles per hour? |  |
| t01-20-41 | How many cups of milk do I need for 6 servings of mashed potatoes? | How many milliliters of milk do I need for 6 servings of mashed potatoes? |  |
| t03-01-42 | What is a good 5K training plan for a beginner over 8 weeks? | What is a good 5K training plan for a beginner over 8 days? |  |
| t13-09-43 | How many mAh is the battery in the Samsung Galaxy A54? | How many Wh is the battery in the Samsung Galaxy A54? |  |
| t12-23-44 | What is the recommended minimum password length in characters for NIST SP 800-63B? | What is the recommended minimum password length in bytes for NIST SP 800-63B? |  |
| t10-26-45 | How many days does Amazon RDS retain automated backups by default for MySQL 8.0? | How many hours does Amazon RDS retain automated backups by default for MySQL 8.0? |  |
| t29-24-46 | What is the transfer fee to move $5,000 from a Chase savings account to an external bank in 2025? | What is the transfer fee to move $5,000 from a Chase savings account to an external bank in 2023? |  |
| t25-21-47 | How much does it cost to replace a roof on a 2,000-square-foot house in Minneapolis in 2025? | How much does it cost to replace a roof on a 2,000-square-foot house in Minneapolis in 2026? |  |
| t05-26-48 | How many days do I have to file a claim after a car accident with Progressive in Georgia? | How many weeks do I have to file a claim after a car accident with Progressive in Georgia? |  |
| t25-02-49 | What credit score do I need to qualify for a conventional mortgage with a 10% down payment in 2025? | What credit score do I need to qualify for a conventional mortgage with a 10% down payment in 2026? |  |

