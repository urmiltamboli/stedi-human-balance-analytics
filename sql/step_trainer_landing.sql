CREATE EXTERNAL TABLE `step_trainer_landing`(
  `sensorreadingtime` bigint COMMENT 'from deserializer', 
  `serialnumber` string COMMENT 'from deserializer', 
  `distancefromobject` int COMMENT 'from deserializer')
ROW FORMAT SERDE 
  'org.openx.data.jsonserde.JsonSerDe' 
STORED AS INPUTFORMAT 
  'org.apache.hadoop.mapred.TextInputFormat' 
OUTPUTFORMAT 
  'org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat'
LOCATION
  's3://udacity-stedi-project-ut/step_trainer/landing/'
TBLPROPERTIES (
  'CreatedByJob'='Step Trainer Landing - Project', 
  'CreatedByJobRun'='jr_d32c5d99cf6e11b58cf84a60ea85a4fdd7b7ff3b23bb4ceda6474926c9054471', 
  'classification'='json')