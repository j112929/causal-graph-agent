"""Optional headless browser acceptance check; requires Playwright and Chromium."""
import sys
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
import tempfile,threading,os
from playwright.sync_api import sync_playwright,expect
from causal_graph_agent.service import make_server
from causal_graph_agent.worker import request
from causal_graph_agent.backends import ProcessBackend
from causal_graph_agent.service_demo import example_nodes

output=Path('results/service-distributed');output.mkdir(parents=True,exist_ok=True)
with tempfile.TemporaryDirectory() as folder:
    server=make_server(folder,{'reader':'r','operator':'o','worker':'w'})
    thread=threading.Thread(target=server.serve_forever,daemon=True);thread.start()
    url=f'http://127.0.0.1:{server.server_port}'
    try:
        request(url,'o','/api/runs',{'nodes':example_nodes(),'metadata':{'title':'Verified concurrent workflow',
            'causal_graph':{'nodes':[{'id':'x'},{'id':'y'},{'id':'result'}],
                           'edges':[{'source':'x','target':'result'},{'source':'y','target':'result'}]}}})
        ProcessBackend().run(url,'w',2)
        with sync_playwright() as p:
            options={'headless':True,'args':['--no-sandbox']}
            if os.environ.get('CHROMIUM_PATH'): options['executable_path']=os.environ['CHROMIUM_PATH']
            browser=p.chromium.launch(**options)
            page=browser.new_page(viewport={'width':1280,'height':900})
            errors=[];page.on('pageerror',lambda error:errors.append(str(error)))
            page.goto(url);page.locator('#token').fill('r');page.get_by_role('button',name='Connect').click()
            expect(page.locator('#diagram rect')).to_have_count(3)
            boxes=[page.locator('#diagram rect').nth(i).bounding_box() for i in range(3)]
            assert boxes[0]['x']==boxes[1]['x'] and boxes[2]['x']>boxes[0]['x']
            page.screenshot(path=str(output/'dashboard.png'))
            for view in ('causal','timeline','patches','experiments','memory','policies'):
                page.locator('#view').select_option(view);expect(page.locator('#status')).to_have_text('Loaded '+view)
            assert not errors,errors
            page.set_viewport_size({'width':390,'height':844});page.locator('#view').select_option('graph')
            expect(page.locator('#diagram rect')).to_have_count(3)
            page.screenshot(path=str(output/'dashboard-mobile.png'))
            browser.close()
        print('Dashboard browser checks passed: seven views, parallel-node layout, desktop and mobile.')
    finally:
        server.shutdown();server.server_close();thread.join();server.telemetry.close()
