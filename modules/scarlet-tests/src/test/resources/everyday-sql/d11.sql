-- analyst: conversion: users with click and buy
select count(*) c from (select user_id from events where label = 'click' intersect select user_id from events where label = 'buy')
