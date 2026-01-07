## Akamai Datastream 2 Listener for InfluxDB
This Python script will listen for POST requests from Akamai Datastream 2, process them and insert into InfluxDB. It's recommended to run this behind a reverse proxy such as Apache or Nginx. 


On the Akamai side, you should configure Datastream 2 to send JSON logs to a "Custom HTTPS Endpoint". You can enable compression if you wish. After configuring the dataset, you should amend the script to ensure you're inserting the fields that you need into InfluxDB.
