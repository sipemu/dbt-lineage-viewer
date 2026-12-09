select * from bom_explosion_1level('CP-45', header_table := '{{ ref("bom_header") }}', component_table := '{{ ref("bom_component") }}')
