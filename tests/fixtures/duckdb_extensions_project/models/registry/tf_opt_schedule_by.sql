select * from opt_schedule_by('{{ ref("opt_jobs") }}', 'job', 'proc', 'due', 'prio', '{{ ref("opt_setups") }}', group_col := 'grp')
