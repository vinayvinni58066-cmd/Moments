# Movie Magic: Smart Movie Ticket Booking System

A cloud-ready, full-stack movie ticket booking application built with **Python (Flask)**, **Boto3**, **Amazon DynamoDB**, **Amazon SNS**, **Amazon EC2**, and **AWS IAM Roles**. It also includes a persistent **Local Demo Mode** (`instance/demo_data.json`) so the entire application runs out-of-the-box without AWS credentials.

---

## 1. Project Overview

**Movie Magic** eliminates box-office queues and manual seat-checking by giving moviegoers a fast, responsive web platform to browse movies by city, genre, and language, inspect real-time theatre seat maps (VIP, Premium, Regular), book seats atomically, and receive instant confirmation notifications via Amazon SNS.

## 2. Problem Statement

Traditional movie ticket booking often means long queues, limited availability, and no clear confirmation of what was booked. Moviegoers need a fast and reliable way to find shows in their city, choose seats, and get instant confirmation, even during busy periods such as weekends and big releases. Movie Magic solves this by persisting every booking in Amazon DynamoDB and dispatching instant confirmation notifications through Amazon SNS, hosted on Amazon EC2 with least-privilege IAM instance profiles.

## 3. Key Features

- **User Registration & Authentication:** Secure sign-up and sign-in with salted password hashing (`werkzeug.security`), plus 1-click demo moviegoer and admin accounts in Local Demo Mode.
- **Movie Discovery & Filtering:** Search by title, cast, or genre, and filter by city (Mumbai, Bengaluru, Delhi, Hyderabad, Chennai), genre, and language.
- **Interactive 96-Seat Theatre Map:** Live seat availability across 8 rows (`A`–`H`, 12 seats/row) with tiered pricing (VIP, Premium, Regular) and convenience fee calculation.
- **Atomic Seat Locking & Booking:** Prevents double-booking of already occupied seats and stores full ticket passes in DynamoDB (or `instance/demo_data.json` locally).
- **Instant SNS Notifications:** Publishes `BOOKING_CONFIRMED` and `BOOKING_CANCELLED` events to Amazon SNS (or logs simulated SNS receipts locally).
- **My Bookings & Cancellation:** View digital tickets, SNS receipt IDs, and cancel bookings to automatically release seats back to the showtime.
- **Admin Console:** Add/delete movies, schedule new showtimes, and inspect SNS notification dispatch logs.

## 4. Technology Stack

- **Backend:** Python 3.12, Flask 3.1, Gunicorn
- **AWS SDK:** Boto3 / Botocore (default credential provider chain)
- **Frontend:** HTML5, CSS3, Vanilla JavaScript
- **Database:** Amazon DynamoDB (AWS Mode) / JSON file store in `instance/demo_data.json` (Local Demo Mode)
- **Notifications:** Amazon SNS (AWS Mode) / Local SNS Simulation Log (Local Demo Mode)
- **Cloud Hosting & Security:** Amazon EC2 + AWS IAM Roles & Instance Profiles

## 5. Project Folder Structure

```text
MECH NOVA/
├── app.py                      # Single-file Flask backend, APIs, DynamoDB & SNS integration
├── requirements.txt            # Python dependencies
├── iam_policy.json             # Least-privilege IAM policy for EC2 instance profile
├── README.md                   # Documentation & AWS deployment guide
├── .gitignore
├── instance/
│   └── demo_data.json          # Persistent local demo database & SNS simulation log
├── static/
│   ├── css/
│   │   └── style.css           # Responsive dark cinema UI styles
│   ├── js/
│   │   └── script.js           # Shared API, toast, and city state helpers
│   └── images/                 # Custom SVG movie posters
└── templates/
    ├── base.html               # Shared layout, navbar, and footer
    ├── index.html              # Home page with hero, filters, and movie grid
    ├── movie_detail.html       # Movie details & city-filtered showtimes
    ├── seat_selection.html     # Interactive seat map & booking confirmation modal
    ├── bookings.html           # My Bookings & SNS notification history
    ├── auth.html               # Sign In & Registration page
    └── admin.html              # Admin console for movies, shows, and SNS logs
```

## 6. Application Architecture

```text
[ Browser (HTML5/CSS3/JS) ]
           │  HTTP / REST JSON
           ▼
[ Amazon EC2 (Gunicorn + Flask app.py) ] ──(IAM Instance Profile)──┐
           │                                                       │
           ├──► [ Amazon DynamoDB ]                                │
           │      • MovieMagic_Users                               │
           │      • MovieMagic_Movies                              │
           │      • MovieMagic_Shows                               │
           │      • MovieMagic_Bookings                            │
           │                                                       │
           └──► [ Amazon SNS Topic ] ──► Email / SMS Subscribers ◄─┘
```

In `APP_MODE=auto` (default), `app.py` checks whether AWS DynamoDB is reachable via Boto3's default credential chain. If AWS credentials or tables are not present locally, it seamlessly starts in **Local Demo Mode** using `instance/demo_data.json`.

## 7. DynamoDB Table Design

| Table Name | Partition Key | Key Type | Purpose & Core Attributes |
| :--- | :--- | :--- | :--- |
| `MovieMagic_Users` | `user_id` | String (`S`) | Stores registered users (`name`, `email`, `phone`, `city`, `role`, `password_hash`, `created_at`) |
| `MovieMagic_Movies` | `movie_id` | String (`S`) | Movie catalog (`title`, `genre`, `language`, `duration_mins`, `rating`, `certificate`, `cities`, `cast`, `synopsis`) |
| `MovieMagic_Shows` | `show_id` | String (`S`) | Showtimes & seat occupancy (`movie_id`, `theatre_name`, `city`, `screen_name`, `show_date`, `show_time`, `price_regular`, `price_premium`, `price_vip`, `booked_seats`) |
| `MovieMagic_Bookings` | `booking_id` | String (`S`) | Ticket bookings (`user_id`, `user_email`, `show_id`, `movie_title`, `seats`, `total_amount`, `status`, `sns_message_id`, `created_at`) |

### AWS CLI Table Creation Commands

```bash
aws dynamodb create-table --table-name MovieMagic_Users \
  --attribute-definitions AttributeName=user_id,AttributeType=S \
  --key-schema AttributeName=user_id,KeyType=HASH \
  --billing-mode PAY_PER_REQUEST --region ap-south-1

aws dynamodb create-table --table-name MovieMagic_Movies \
  --attribute-definitions AttributeName=movie_id,AttributeType=S \
  --key-schema AttributeName=movie_id,KeyType=HASH \
  --billing-mode PAY_PER_REQUEST --region ap-south-1

aws dynamodb create-table --table-name MovieMagic_Shows \
  --attribute-definitions AttributeName=show_id,AttributeType=S \
  --key-schema AttributeName=show_id,KeyType=HASH \
  --billing-mode PAY_PER_REQUEST --region ap-south-1

aws dynamodb create-table --table-name MovieMagic_Bookings \
  --attribute-definitions AttributeName=booking_id,AttributeType=S \
  --key-schema AttributeName=booking_id,KeyType=HASH \
  --billing-mode PAY_PER_REQUEST --region ap-south-1
```

## 8. IAM Role and Permission Requirements

- **Never hardcode AWS access keys or secret keys** in source code, `.env`, or frontend files.
- Create an IAM Role for **EC2** (`MovieMagicEC2Role`) and attach the least-privilege policy defined in [`iam_policy.json`](iam_policy.json), which grants only:
  - `dynamodb:GetItem`, `PutItem`, `UpdateItem`, `DeleteItem`, `Scan`, `Query`, `DescribeTable` on the four `MovieMagic_*` tables.
  - `sns:Publish`, `sns:GetTopicAttributes` on the `MovieMagicNotifications` SNS topic.
- Attach `MovieMagicEC2Role` as the **Instance Profile** on your EC2 instance.

## 9. SNS Topic Configuration

1. Create a Standard SNS Topic:
   ```bash
   aws sns create-topic --name MovieMagicNotifications --region ap-south-1
   ```
2. Subscribe your notification email endpoint(s) and confirm the subscription link sent by AWS:
   ```bash
   aws sns subscribe \
     --topic-arn arn:aws:sns:ap-south-1:<ACCOUNT_ID>:MovieMagicNotifications \
     --protocol email \
     --notification-endpoint your-email@example.com
   ```
3. Set `SNS_TOPIC_ARN` in the EC2 environment to the topic ARN.

## 10. Local Installation Instructions

```powershell
# 1. Create and activate virtual environment
python -m venv .venv
.\.venv\Scripts\Activate.ps1

# 2. Install dependencies
pip install -r requirements.txt
```

## 11. How to Run the Application

```powershell
# Run locally (starts in Local Demo Mode on http://127.0.0.1:5000)
.\.venv\Scripts\python.exe app.py
```

### Demo Accounts (Local Demo Mode)
- **Moviegoer:** `alex@moviemagic.io` / `Movie@123`
- **Admin:** `admin@moviemagic.io` / `Admin@123`

## 12. AWS EC2 Deployment Steps

1. Launch an **Amazon Linux 2023** or **Ubuntu 24.04** EC2 instance with inbound rules for **SSH (22)** and **HTTP (80)** / **Custom TCP (5000)**.
2. Attach the `MovieMagicEC2Role` IAM instance profile to the EC2 instance.
3. SSH into the instance, clone the repository, and install dependencies:
   ```bash
   python3 -m venv .venv
   source .venv/bin/activate
   pip install -r requirements.txt
   ```
4. Export the non-secret environment variables (see Section 13) and start Gunicorn:
   ```bash
   gunicorn --workers 3 --bind 0.0.0.0:5000 app:app
   ```
5. Optionally place **Nginx** in front of port `5000` on port `80` and configure `systemd` to keep Gunicorn running.

## 13. Environment Variable Configuration

Only non-secret configuration is stored in environment variables:

| Variable | Default | Description |
| :--- | :--- | :--- |
| `APP_MODE` | `auto` | `auto` (AWS if available, else local), `aws`, or `local` |
| `AWS_REGION` | `ap-south-1` | AWS region for DynamoDB and SNS |
| `DYNAMODB_USERS_TABLE` | `MovieMagic_Users` | DynamoDB table for users |
| `DYNAMODB_MOVIES_TABLE` | `MovieMagic_Movies` | DynamoDB table for movies |
| `DYNAMODB_SHOWS_TABLE` | `MovieMagic_Shows` | DynamoDB table for shows |
| `DYNAMODB_BOOKINGS_TABLE` | `MovieMagic_Bookings` | DynamoDB table for bookings |
| `SNS_TOPIC_ARN` | *(empty)* | ARN of the Amazon SNS topic |
| `FLASK_SECRET_KEY` | *(auto-generated)* | Flask session signing key for production |
| `PORT` | `5000` | HTTP server port |

## 14. Testing Instructions

1. Verify health endpoint: `GET /api/health`
2. Browse movies on `/`, filter by city/genre/language, and search by title.
3. Sign in on `/login` (or register a new account on `/register`).
4. Open a movie, pick a showtime, select seats on `/book/<show_id>`, and confirm booking.
5. Verify the booking and SNS receipt appear on `/bookings` and persist in `instance/demo_data.json` across restarts.
6. Test booking cancellation on `/bookings` and confirm seats are released.
7. Sign in as Admin and test adding/deleting a movie or show on `/admin`.
