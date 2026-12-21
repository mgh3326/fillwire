package marketevents

// Kinds and fields follow AT kis_ksd_dividends.py (hk 6583, hk 6662).
type ksdSpec struct {
	kind, label, dateField string
	dateFields             []string
	amounts                []ksdAmount
	identityFields         []string
}

type ksdAmount struct{ field, unit string }

var ksdSpecs = []ksdSpec{
	{kind: "dividend", dateField: "record_date"},
	{"paidin_capin", "유상증자", "record_date", []string{"right_dt", "sub_term_ft", "sub_term", "list_date"}, []ksdAmount{{"tot_issue_stk_qty", "shares"}, {"issue_stk_qty", "shares"}, {"fix_rate", "%"}, {"disc_rate", "%"}, {"fix_price", "KRW"}}, []string{"stk_kind", "fix_price", "issue_stk_qty"}},
	{"bonus_issue", "무상증자", "record_date", []string{"right_dt", "odd_pay_dt", "list_date"}, []ksdAmount{{"fix_rate", "%"}, {"odd_rec_price", "KRW"}, {"tot_issue_stk_qty", "shares"}, {"issue_stk_qty", "shares"}}, []string{"stk_kind", "fix_rate", "issue_stk_qty"}},
	{"purreq", "주식매수청구", "record_date", []string{"opp_opi_rcpt_term", "buy_req_rcpt_term"}, []ksdAmount{{"buy_req_price", "KRW"}}, []string{"stk_kind", "buy_req_price"}},
	{"merger_split", "합병·분할", "record_date", []string{"td_stop_dt", "list_dt", "odd_amt_pay_dt"}, []ksdAmount{{"merge_rate", "ratio"}, {"tot_issue_stk_qty", "shares"}, {"issue_stk_qty", "shares"}}, []string{"seq", "opp_cust_cd", "merge_type"}},
	{"rev_split", "액면교체·병합", "record_date", []string{"td_stop_dt", "list_dt"}, []ksdAmount{{"inter_bf_face_amt", "KRW"}, {"inter_af_face_amt", "KRW"}}, []string{"stk_kind", "inter_bf_face_amt", "inter_af_face_amt"}},
	{"cap_dcrs", "자본감소", "record_date", []string{"td_stop_dt", "list_dt"}, []ksdAmount{{"reduce_cap_rate", "%"}}, []string{"reduce_cap_type", "stk_kind", "reduce_cap_rate"}},
	{"list_info", "상장정보", "list_dt", nil, []ksdAmount{{"issue_stk_qty", "shares"}, {"tot_issue_stk_qty", "shares"}, {"issue_price", "KRW"}}, []string{"issue_type", "stk_kind", "issue_price", "issue_stk_qty"}},
	{"pub_offer", "공모주 청약", "record_date", []string{"subscr_dt", "pay_dt", "refund_dt", "list_dt"}, []ksdAmount{{"fix_subscr_pri", "KRW"}, {"face_value", "KRW"}, {"pub_bf_cap", "KRW"}, {"pub_af_cap", "KRW"}, {"assign_stk_qty", "shares"}}, []string{"lead_mgr", "fix_subscr_pri", "assign_stk_qty"}},
	{"forfeit", "실권주", "record_date", []string{"subscr_dt", "refund_dt", "list_dt"}, []ksdAmount{{"subscr_price", "KRW"}, {"subscr_stk_qty", "shares"}}, []string{"lead_mgr", "subscr_price", "subscr_stk_qty"}},
	{"mand_deposit", "의무예치", "depo_date", nil, []ksdAmount{{"stk_qty", "shares"}, {"tot_issue_qty_per_rate", "%"}}, []string{"depo_reason", "stk_qty", "tot_issue_qty_per_rate"}},
	{"sharehld_meet", "주주총회", "gen_meet_dt", []string{"record_date"}, []ksdAmount{{"vote_tot_qty", "shares"}}, []string{"gen_meet_type", "agenda"}},
}
