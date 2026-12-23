# Movie Magic — Full-Stack Movie Ticket Booking Platform

## 1. Project Overview
**Movie Magic** is a full-stack cloud-ready movie ticket booking platform built with **Python (Flask)**, **Boto3**, **Amazon DynamoDB**, **Amazon SNS**, **AWS IAM**, and a responsive **HTML5/CSS3/JavaScript** frontend.

It supports both:
- **AWS Cloud Mode:** Persists movies, showtimes, and bookings in **Amazon DynamoDB**, publishes real-time alerts to **Amazon SNS**, and authenticates securely on **Amazon EC2** via an **IAM Instance Profile** (zero hardcoded credentials).
- **Local Demo Mode:** Runs seamlessly offline or without AWS credentials using persistent JSON storage (`instance/demo_data.json`) and local SNS notification simulation.

---

## 2. Problem Statement
Moviegoers need a fast, intuitive platform to discover currently playing and upcoming films, compare showtimes across theatres and cities, visually select specific seats by tier (Standard, Premium, VIP), receive instant booking confirmations, and cancel reservations when plans change. Simultaneously, theatre administrators need a unified dashboard to manage movie catalogs, schedule showtimes, track ticket revenue, and monitor notification delivery.

---

## 3. Key Features
- **Movie Discovery & Filtering:** Browse *Now Showing* and *Coming Soon* titles; filter by genre, language, or search by title, cast, and director.
- **Showtime Explorer:** View showtimes grouped by theatre, city, screen type (IMAX, Dolby Atmos, 4DX), and date with live remaining seat counts.
- **Interactive 80-Seat Cinema Map:** 8 rows (`A–H`) × 10 seats (`1–10`) across **Standard (`A–C`)**, **Premium (`D–F`)**, and **VIP Recliner (`G–H`)** tiers with real-time price and convenience-fee calculation.
- **Booking & E-Ticket Management:** Atomic seat reservation, instant confirmation modal, booking lookup by Booking ID or email, and one-click cancellation that releases seats back to inventory.
- **Theatre Admin Dashboard:** Full CRUD for movies and showtimes, KPI metrics (movies, showtimes, confirmed bookings, total revenue), customer booking table, and SNS notification log with manual test trigger.
- **Amazon SNS Event Notifications:** Automatic alerts for `BOOKING_CONFIRMED`, `BOOKING_CANCELLED`, `NEW_MOVIE_ADDED`, and `NEW_SHOWTIME_ADDED`.

---

## 4. Technology Stack
- **Backend:** Python 3.12, Flask 3.x, Gunicorn
- **AWS SDK:** Boto3 (default credential provider chain)
- **Database:** Amazon DynamoDB (AWS Mode) / Persistent JSON in `instance/demo_data.json` (Local Demo Mode)
- **Notifications:** Amazon SNS (AWS Mode) / Simulated event log (Local Demo Mode)
- **Cloud Hosting & Security:** Amazon EC2 + AWS IAM Roles & Instance Profiles
- **Frontend:** HTML5, CSS3, Vanilla JavaScript (Fetch API)

---

## 5. Project Folder Structure
```text
MM/
├── app.py                      # Single-file Flask backend, REST APIs, DynamoDB & SNS integration
├── requirements.txt            # Python dependencies
├── iam_policy.json             # Least-privilege IAM policy for EC2 Instance Profile
├── README.md                   # Documentation & AWS deployment guide
├── .gitignore                  # Ignored files (.venv, __pycache__, .env)
├── templates/
│   ├── base.html               # Shared layout, navbar, mode badge, SNS drawer
│   ├── index.html              # Home page & movie catalog
│   ├── movie_detail.html       # Movie synopsis & showtimes
│   ├── seats.html              # Interactive seat map & checkout
│   ├── bookings.html           # Booking lookup & cancellation
│   └── admin.html              # Theatre admin dashboard
├── static/
│   ├── css/style.css           # Responsive dark-cinema theme
│   ├── js/script.js            # Frontend API & UI logic
│   └── images/*.svg            # Local movie poster assets
└── instance/
    └── demo_data.json          # Persistent local demo database
```

---

## 6. Application Architecture
```text
[ Browser (HTML5/CSS3/JS) ]
           │  HTTPS / REST JSON
           ▼
[ Amazon EC2 (Gunicorn + Flask app.py) ]
           │  Boto3 + IAM Instance Profile
     ┌─────┴──────────────┐
     ▼                    ▼
[ Amazon DynamoDB ]  [ Amazon SNS ]
  - Movies             - Booking Confirmed
  - Showtimes          - Booking Cancelled
  - Bookings           - New Movie/Showtime
```

---

## 7. DynamoDB Table Design

| Table Name | Partition Key | Sort Key | Purpose |
| :--- | :--- | :--- | :--- |
| `MovieMagic_Movies` | `movie_id` (S) | — | Stores movie metadata, status, and poster path |
| `MovieMagic_Showtimes` | `movie_id` (S) | `showtime_id` (S) | Stores theatre, screen, date/time, tier prices, and `booked_seats` list |
| `MovieMagic_Bookings` | `booking_id` (S) | — | Stores customer reservation details, seats, totals, and status |

### AWS CLI Table Creation Commands
```bash
aws dynamodb create-table \
  --table-name MovieMagic_Movies \
  --attribute-definitions AttributeName=movie_id,AttributeType=S \
  --key-schema AttributeName=movie_id,KeyType=HASH \
  --billing-mode PAY_PER_REQUEST

aws dynamodb create-table \
  --table-name MovieMagic_Showtimes \
  --attribute-definitions AttributeName=movie_id,AttributeType=S AttributeName=showtime_id,AttributeType=S \
  --key-schema AttributeName=movie_id,KeyType=HASH AttributeName=showtime_id,KeyType=RANGE \
  --billing-mode PAY_PER_REQUEST

aws dynamodb create-table \
  --table-name MovieMagic_Bookings \
  --attribute-definitions AttributeName=booking_id,AttributeType=S \
  --key-schema AttributeName=booking_id,KeyType=HASH \
  --billing-mode PAY_PER_REQUEST
```

---

## 8. IAM Role and Permission Requirements
Never hardcode AWS access keys or secret keys. Attach an **IAM Role** (via an **EC2 Instance Profile**) to the EC2 instance using the least-privilege policy provided in `iam_policy.json`:

1. Open **AWS IAM Console → Policies → Create Policy** and paste `iam_policy.json` (scope account/region ARNs as needed).
2. Create an **IAM Role** for trusted entity **AWS Service → EC2** and attach the policy.
3. Attach the IAM Role to your EC2 instance (**Actions → Security → Modify IAM role**).

---

## 9. SNS Topic Configuration
1. Create an SNS Standard Topic:
   ```bash
   aws sns create-topic --name MovieMagicNotifications
   ```
2. Subscribe an email or SMS endpoint to receive notifications:
   ```bash
   aws sns subscribe \
     --topic-arn arn:aws:sns:us-east-1:<ACCOUNT_ID>:MovieMagicNotifications \
     --protocol email \
     --notification-endpoint your-email@example.com
   ```
3. Confirm the subscription from your inbox and set `SNS_TOPIC_ARN` in the EC2 environment.

---

## 10. Local Installation Instructions
```bash
python -m venv .venv
# Windows PowerShell:
.\.venv\Scripts\Activate.ps1
# Linux / macOS:
# source .venv/bin/activate

pip install -r requirements.txt
```

---

## 11. How to Run the Application
```bash
python app.py
```
Open **http://127.0.0.1:5000** in your browser. By default, when AWS credentials/tables are not configured, the app runs in **Local Demo Mode** and persists all changes in `instance/demo_data.json`.

---

## 12. AWS EC2 Deployment Steps
1. Launch an **Amazon Linux 2023** or **Ubuntu 24.04** EC2 instance with an attached **IAM Instance Profile** (Section 8) and Security Group allowing inbound TCP `80`/`443` (or `5000` for testing).
2. Install Python 3 and clone/copy the project to `/opt/movie-magic`.
3. Create `.venv` and install dependencies:
   ```bash
   python3 -m venv .venv
   source .venv/bin/activate
   pip install -r requirements.txt
   ```
4. Export non-secret environment variables (Section 13) and start with Gunicorn:
   ```bash
   gunicorn --workers 3 --bind 0.0.0.0:5000 app:app
   ```

---

## 13. Environment Variable Configuration
Use environment variables **only for non-secret configuration** (never store `AWS_ACCESS_KEY_ID` or `AWS_SECRET_ACCESS_KEY` in code or frontend):

| Variable | Default | Description |
| :--- | :--- | :--- |
| `APP_MODE` | `auto` | `auto`, `demo`, or `aws` |
| `USE_AWS` | `false` | Set `true` on EC2 to enable DynamoDB/SNS |
| `AWS_REGION` | `us-east-1` | AWS region for DynamoDB & SNS |
| `DYNAMODB_MOVIES_TABLE` | `MovieMagic_Movies` | DynamoDB movies table name |
| `DYNAMODB_SHOWTIMES_TABLE` | `MovieMagic_Showtimes` | DynamoDB showtimes table name |
| `DYNAMODB_BOOKINGS_TABLE` | `MovieMagic_Bookings` | DynamoDB bookings table name |
| `SNS_TOPIC_ARN` | `""` | ARN of `MovieMagicNotifications` topic |
| `PORT` | `5000` | HTTP port for Flask server |

---

## 14. Testing Instructions
Verify health, CRUD operations, seat booking, cancellation, and persistence:
```bash
# Health check
curl http://127.0.0.1:5000/api/health

# List movies
curl http://127.0.0.1:5000/api/movies

# Create a booking
curl -X POST http://127.0.0.1:5000/api/bookings \
  -H "Content-Type: application/json" \
  -d '{"showtime_id":"SHW-101","customer_name":"Test User","customer_email":"test@example.com","seats":["A1","A2"]}'
```
