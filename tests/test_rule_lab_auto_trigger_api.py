import io
import json
from unittest.mock import patch

from tests.test_rule_lab_auto_trigger import PromotionFixture
from pc28touzhu.api.app import PlatformApiApplication, build_testing_environ
from pc28touzhu.auth import SESSION_COOKIE_NAME, build_session_cookie_value

PREFIX='/api/platform/rule-lab/'


class PromotionApiTests(PromotionFixture):
    def setUp(self):
        super().setUp()
        self.app=PlatformApiApplication(self.repo,'offline','fixture-secret',rule_lab_service=self.service)

    def request(self,path,body=None,*,uid=None,anonymous=False,method=None,raw=None,query=''):
        uid=self.uid if uid is None else uid
        headers={} if anonymous else {'HTTP_COOKIE':SESSION_COOKIE_NAME+'='+build_session_cookie_value(uid,'fixture-secret')}
        env=build_testing_environ(path,method=method or ('GET' if body is None else 'POST'),body=body,headers=headers,query=query)
        if raw is not None:
            env['wsgi.input']=io.BytesIO(raw);env['CONTENT_LENGTH']=str(len(raw))
        captured={}
        def respond(status,headers):captured.update(status=int(status.split()[0]),headers=dict(headers))
        output=b''.join(self.app(env,respond))
        captured['body']=json.loads(output) if output else None
        return captured

    def test_real_http_preview_create_retry_list_and_origin(self):
        p=self.request(PREFIX+'auto-trigger-preview',{'origin':self.origin})
        self.assertEqual(p['status'],200,p)
        d=p['body']['draft'];d['delivery_target_ids']=[self.target['id']]
        p=self.request(PREFIX+'auto-trigger-preview',{'origin':self.origin,'draft':d})
        request=self.request_for(p['body'])
        created=self.request(PREFIX+'auto-trigger-create',request)
        self.assertEqual(created['status'],201,created)
        self.assertEqual(self.request(PREFIX+'auto-trigger-create',request)['status'],200)
        rid=created['body']['rule_id']
        with patch.object(self.store,'initialize',side_effect=AssertionError('GET cannot migrate laboratory')):
            detail=self.request('/api/platform/auto-trigger-rules/'+str(rid)+'/lab-origin')
        self.assertEqual(detail['status'],200,detail)
        self.assertEqual(detail['body']['origin']['source_experiment_id'],self.eid)
        rules=self.request('/api/platform/auto-trigger-rules')['body']['items']
        self.assertEqual(rules[0]['lab_origin']['rule_id'],rid)
        self.assertNotIn('snapshot',rules[0]['lab_origin'])
        self.assertEqual(self.request(PREFIX+'auto-trigger-links',{'origin':self.origin})['body']['items'][0]['rule_id'],rid)
        self.assertEqual(p['headers']['Cache-Control'],'no-store')
        self.assertNotIn('SECRET_SENTINEL',json.dumps([p,created,detail,rules]))

    def test_authentication_ownership_methods_and_size(self):
        path=PREFIX+'auto-trigger-preview'
        self.assertEqual(self.request(path,{'origin':self.origin},anonymous=True)['status'],401)
        regular=self.repo.create_user_record(username='regular',role='user')['id']
        self.assertEqual(self.request(path,{'origin':self.origin},uid=regular)['status'],403)
        self.assertEqual(self.request(path,{'origin':self.origin},uid=self.other)['status'],404)
        self.assertEqual(self.request(path,method='GET')['status'],405)
        self.assertEqual(self.request(path,{},raw=b' '*65537)['status'],400)
        for kind in ([],{},False,None):
            with self.subTest(kind=kind):
                self.assertEqual(self.request(path,{'origin':{'kind':kind}})['status'],400)
        for extra in ('user_id','conditions','source_url'):
            self.assertEqual(self.request(path,{'origin':self.origin,extra:1})['status'],400)

    def test_origin_endpoint_has_strict_owner_even_for_admin(self):
        created=self.create()
        path='/api/platform/auto-trigger-rules/'+str(created['rule_id'])+'/lab-origin'
        self.assertEqual(self.request(path,uid=self.other)['status'],404)
        self.assertEqual(self.request(path,method='POST',body={})['status'],405)
        self.assertEqual(self.request(path,query='bad=1')['status'],400)
